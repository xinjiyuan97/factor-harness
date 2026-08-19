//! Deterministic Arrow batch execution for compiled factor plans.
#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::float_cmp,
    clippy::from_iter_instead_of_collect
)]

mod artifact;
mod service;

pub use artifact::{
    ArtifactCacheEntry, ArtifactError, ArtifactInputs, ArtifactManifest, ArtifactOutput,
    ArtifactPayload, ArtifactType, LocalArtifactCache, PublishedArtifact, publish_artifact,
    publish_factor_artifact, read_verified_json, read_verified_parquet,
};
pub use service::{
    SnapshotExecutionOutput, SnapshotExecutionRequest, SnapshotScanStatistics,
    execute_snapshot_factor,
};

use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int32Array, Int64Array, RecordBatch, StringArray, TimestampNanosecondArray, UInt32Array,
    UInt64Array,
};
use arrow_schema::{ArrowError, DataType, Field, Schema, TimeUnit};
use arrow_select::concat::concat_batches;
use fh_compiler::{ExecutionPlan, PlanNode};
use fh_ir::NullPolicy;
use fh_operators::ScalarType;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

const NANOS_PER_DAY: i64 = 86_400_000_000_000;
const COMPUTE_INVALID_FLAG: u32 = 1 << 31;

/// Aligned input batches for one execution chunk, keyed by `FactorSpec` input alias.
#[derive(Clone, Debug)]
pub struct BatchChunk {
    pub inputs: BTreeMap<String, RecordBatch>,
}

/// Execution statistics suitable for experiment evidence and performance baselines.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct BatchStatistics {
    pub input_chunks: usize,
    pub input_rows: u64,
    pub output_rows: u64,
    pub nodes_evaluated: usize,
}

/// Factor artifact rows plus deterministic execution statistics.
#[derive(Debug)]
pub struct BatchOutput {
    pub batch: RecordBatch,
    pub statistics: BatchStatistics,
}

/// Local deterministic Arrow engine.
#[derive(Clone, Copy, Debug, Default)]
pub struct BatchEngine;

impl BatchEngine {
    /// Executes a self-hashed plan over aligned chunks.
    ///
    /// Chunks are concatenated by input alias before evaluation. This is intentionally a
    /// correctness-first P0 implementation: rolling state and cross-section barriers are
    /// therefore invariant to caller chunk boundaries. Later partition executors may stream
    /// while preserving the same state/barrier semantics.
    ///
    /// # Errors
    ///
    /// Returns an error for a modified plan, missing/misaligned inputs, unsupported Arrow
    /// columns, invalid operator arguments, numeric failures, or Arrow construction errors.
    pub fn execute(
        &self,
        plan: &ExecutionPlan,
        chunks: &[BatchChunk],
    ) -> Result<BatchOutput, BatchError> {
        plan.verify_hash()?;
        let inputs = concatenate_chunks(chunks)?;
        validate_alignment(&inputs)?;
        let metadata = ExecutionMetadata::from_inputs(&inputs)?;
        let mut values = BTreeMap::<String, ColumnValue>::new();
        for node in &plan.nodes {
            let value = if let Some(binding) = &node.input_binding {
                let batch = inputs
                    .get(&binding.alias)
                    .ok_or_else(|| BatchError::MissingInputAlias(binding.alias.clone()))?;
                let column = batch.column_by_name(&binding.field).ok_or_else(|| {
                    BatchError::MissingInputColumn {
                        alias: binding.alias.clone(),
                        field: binding.field.clone(),
                    }
                })?;
                input_column(column, &node.value_type.scalar)?
            } else {
                let node_inputs = node
                    .inputs
                    .iter()
                    .map(|input| {
                        values
                            .get(input)
                            .ok_or_else(|| BatchError::PlanningInvariant(input.clone()))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                evaluate_node(node, &node_inputs, &metadata, plan.null_policy)?
            };
            if value.len() != metadata.len() {
                return Err(BatchError::OutputLengthMismatch(node.id.clone()));
            }
            values.insert(node.id.clone(), value);
        }
        let root = values
            .get(&plan.root)
            .ok_or_else(|| BatchError::PlanningInvariant(plan.root.clone()))?;
        let batch = build_factor_batch(plan, root, &metadata)?;
        let output_rows = u64::try_from(batch.num_rows()).map_err(|_| BatchError::RowOverflow)?;
        Ok(BatchOutput {
            batch,
            statistics: BatchStatistics {
                input_chunks: chunks.len(),
                input_rows: output_rows,
                output_rows,
                nodes_evaluated: plan.nodes.len(),
            },
        })
    }
}

fn concatenate_chunks(chunks: &[BatchChunk]) -> Result<BTreeMap<String, RecordBatch>, BatchError> {
    let first = chunks.first().ok_or(BatchError::MissingChunks)?;
    if first.inputs.is_empty() {
        return Err(BatchError::MissingInputs);
    }
    let aliases = first.inputs.keys().cloned().collect::<Vec<_>>();
    for chunk in chunks {
        if chunk.inputs.keys().ne(aliases.iter()) {
            return Err(BatchError::ChunkAliasesMismatch);
        }
    }
    aliases
        .into_iter()
        .map(|alias| {
            let batches = chunks
                .iter()
                .map(|chunk| {
                    chunk
                        .inputs
                        .get(&alias)
                        .ok_or_else(|| BatchError::MissingInputAlias(alias.clone()))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let schema = batches[0].schema();
            let batch = concat_batches(&schema, batches)?;
            Ok((alias, batch))
        })
        .collect()
}

fn validate_alignment(inputs: &BTreeMap<String, RecordBatch>) -> Result<(), BatchError> {
    let (first_alias, first) = inputs.first_key_value().ok_or(BatchError::MissingInputs)?;
    let first_instrument = required_array::<UInt64Array>(first, first_alias, "instrument_id")?;
    let first_event = required_array::<TimestampNanosecondArray>(first, first_alias, "event_time")?;
    for (alias, batch) in inputs.iter().skip(1) {
        if batch.num_rows() != first.num_rows() {
            return Err(BatchError::InputRowsMismatch);
        }
        let instrument = required_array::<UInt64Array>(batch, alias, "instrument_id")?;
        let event = required_array::<TimestampNanosecondArray>(batch, alias, "event_time")?;
        for row in 0..first.num_rows() {
            if null_or_value_u64(first_instrument, row) != null_or_value_u64(instrument, row)
                || null_or_value_i64(first_event, row) != null_or_value_i64(event, row)
            {
                return Err(BatchError::InputKeysMismatch { row });
            }
        }
    }
    Ok(())
}

fn null_or_value_u64(array: &UInt64Array, row: usize) -> Option<u64> {
    (!array.is_null(row)).then(|| array.value(row))
}

fn null_or_value_i64(array: &TimestampNanosecondArray, row: usize) -> Option<i64> {
    (!array.is_null(row)).then(|| array.value(row))
}

#[derive(Debug)]
struct ExecutionMetadata {
    instrument_id: Arc<UInt64Array>,
    event_time: Arc<TimestampNanosecondArray>,
    trading_date: Arc<Date32Array>,
    source_max_available_at: Arc<TimestampNanosecondArray>,
    quality_flags: Arc<UInt32Array>,
}

impl ExecutionMetadata {
    fn from_inputs(inputs: &BTreeMap<String, RecordBatch>) -> Result<Self, BatchError> {
        let (first_alias, first) = inputs.first_key_value().ok_or(BatchError::MissingInputs)?;
        let instrument_id =
            Arc::new(required_array::<UInt64Array>(first, first_alias, "instrument_id")?.clone());
        let event_time = Arc::new(
            required_array::<TimestampNanosecondArray>(first, first_alias, "event_time")?.clone(),
        );
        let trading_date = first
            .column_by_name("trading_date")
            .and_then(|array| array.as_any().downcast_ref::<Date32Array>())
            .cloned()
            .map_or_else(
                || {
                    Arc::new(Date32Array::from_iter(event_time.iter().map(|value| {
                        value.and_then(|nanos| i32::try_from(nanos.div_euclid(NANOS_PER_DAY)).ok())
                    })))
                },
                Arc::new,
            );
        let mut maximums = vec![None; first.num_rows()];
        let mut flags = vec![0_u32; first.num_rows()];
        for (alias, batch) in inputs {
            let available =
                required_array::<TimestampNanosecondArray>(batch, alias, "available_at")?;
            let quality = batch
                .column_by_name("quality_flags")
                .and_then(|array| array.as_any().downcast_ref::<UInt32Array>());
            for row in 0..batch.num_rows() {
                if !available.is_null(row) {
                    maximums[row] =
                        Some(maximums[row].map_or(available.value(row), |current: i64| {
                            current.max(available.value(row))
                        }));
                }
                if let Some(quality) = quality
                    && !quality.is_null(row)
                {
                    flags[row] |= quality.value(row);
                }
            }
        }
        Ok(Self {
            instrument_id,
            event_time,
            trading_date,
            source_max_available_at: Arc::new(
                TimestampNanosecondArray::from(maximums).with_timezone("UTC"),
            ),
            quality_flags: Arc::new(UInt32Array::from(flags)),
        })
    }

    fn len(&self) -> usize {
        self.instrument_id.len()
    }
}

fn required_array<'a, T: 'static>(
    batch: &'a RecordBatch,
    alias: &str,
    field: &'static str,
) -> Result<&'a T, BatchError> {
    batch
        .column_by_name(field)
        .and_then(|array| array.as_any().downcast_ref())
        .ok_or_else(|| BatchError::MissingOrInvalidKey {
            alias: alias.to_owned(),
            field,
        })
}

#[derive(Clone, Debug)]
enum ColumnValue {
    Float(Arc<Float64Array>),
    Bool(Arc<BooleanArray>),
    Utf8(Arc<StringArray>),
}

impl ColumnValue {
    fn len(&self) -> usize {
        match self {
            Self::Float(array) => array.len(),
            Self::Bool(array) => array.len(),
            Self::Utf8(array) => array.len(),
        }
    }

    fn float(&self) -> Result<&Float64Array, BatchError> {
        match self {
            Self::Float(array) => Ok(array),
            _ => Err(BatchError::ExpectedNumeric),
        }
    }

    fn boolean(&self) -> Result<&BooleanArray, BatchError> {
        match self {
            Self::Bool(array) => Ok(array),
            _ => Err(BatchError::ExpectedBoolean),
        }
    }

    fn utf8(&self) -> Result<&StringArray, BatchError> {
        match self {
            Self::Utf8(array) => Ok(array),
            _ => Err(BatchError::ExpectedUtf8),
        }
    }
}

#[allow(clippy::too_many_lines)]
fn input_column(array: &ArrayRef, scalar: &ScalarType) -> Result<ColumnValue, BatchError> {
    let floats = match scalar {
        ScalarType::Int32 => array
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|array| array.iter().map(|value| value.map(f64::from)).collect()),
        ScalarType::Int64 => array.as_any().downcast_ref::<Int64Array>().map(|array| {
            array
                .iter()
                .map(|value| value.map(|value| value as f64))
                .collect()
        }),
        ScalarType::UInt32 => array
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|array| array.iter().map(|value| value.map(f64::from)).collect()),
        ScalarType::UInt64 => array.as_any().downcast_ref::<UInt64Array>().map(|array| {
            array
                .iter()
                .map(|value| value.map(|value| value as f64))
                .collect()
        }),
        ScalarType::Float32 => array
            .as_any()
            .downcast_ref::<Float32Array>()
            .map(|array| array.iter().map(|value| value.map(f64::from)).collect()),
        ScalarType::Float64 => array.as_any().downcast_ref::<Float64Array>().cloned(),
        ScalarType::FixedI64 { scale } => {
            let divisor = 10_f64.powi(i32::from(*scale));
            array.as_any().downcast_ref::<Int64Array>().map(|array| {
                array
                    .iter()
                    .map(|value| value.map(|value| value as f64 / divisor))
                    .collect()
            })
        }
        ScalarType::Decimal128 { scale, .. } => {
            let divisor = 10_f64.powi(i32::from(*scale));
            array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .map(|array| {
                    array
                        .iter()
                        .map(|value| value.map(|value| value as f64 / divisor))
                        .collect()
                })
        }
        ScalarType::Bool => {
            return array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .cloned()
                .map(|array| ColumnValue::Bool(Arc::new(array)))
                .ok_or(BatchError::InputTypeMismatch);
        }
        ScalarType::Utf8 | ScalarType::Category => {
            return array
                .as_any()
                .downcast_ref::<StringArray>()
                .cloned()
                .map(|array| ColumnValue::Utf8(Arc::new(array)))
                .ok_or(BatchError::InputTypeMismatch);
        }
        ScalarType::TimestampNsUtc | ScalarType::Date32 => None,
    };
    floats
        .map(|array| ColumnValue::Float(Arc::new(array)))
        .ok_or(BatchError::InputTypeMismatch)
}

#[allow(clippy::too_many_lines)]
fn evaluate_node(
    node: &PlanNode,
    inputs: &[&ColumnValue],
    metadata: &ExecutionMetadata,
    null_policy: NullPolicy,
) -> Result<ColumnValue, BatchError> {
    let operator = node.operator.name();
    match operator {
        "add" => binary_numeric(inputs, |left, right| Some(left + right)),
        "sub" => binary_numeric(inputs, |left, right| Some(left - right)),
        "mul" | "turnover" => binary_numeric(inputs, |left, right| Some(left * right)),
        "div" => binary_numeric(inputs, |left, right| Some(left / right)),
        "safe_div" => binary_numeric(inputs, |left, right| (right != 0.0).then_some(left / right)),
        "negate" => unary_numeric(inputs, |value| Some(-value)),
        "abs" => unary_numeric(inputs, |value| Some(value.abs())),
        "log" => unary_numeric(inputs, |value| (value > 0.0).then(|| value.ln())),
        "exp" => unary_numeric(inputs, |value| {
            Some(value.exp()).filter(|value| value.is_finite())
        }),
        "pow" => {
            if inputs.len() == 1 {
                let exponent = argument_f64(&node.args, "exponent")?;
                unary_numeric(inputs, |value| {
                    Some(value.powf(exponent)).filter(|v| v.is_finite())
                })
            } else {
                binary_numeric(inputs, |left, right| {
                    Some(left.powf(right)).filter(|value| value.is_finite())
                })
            }
        }
        "gt" => compare_numeric(inputs, |left, right| left > right),
        "ge" => compare_numeric(inputs, |left, right| left >= right),
        "lt" => compare_numeric(inputs, |left, right| left < right),
        "le" => compare_numeric(inputs, |left, right| left <= right),
        "eq" => compare_numeric(inputs, |left, right| left == right),
        "where" => where_value(inputs),
        "clip" => clip_value(inputs),
        "is_null" => Ok(is_null(inputs)),
        "coalesce" => coalesce(inputs),
        "lag" => lag(
            inputs[0].float()?,
            &metadata.instrument_id,
            periods(&node.args)?,
        ),
        "diff" => difference(
            inputs[0].float()?,
            &metadata.instrument_id,
            periods(&node.args)?,
            false,
        ),
        "return" => difference(
            inputs[0].float()?,
            &metadata.instrument_id,
            periods(&node.args)?,
            true,
        ),
        "log_return" => log_return(
            inputs[0].float()?,
            &metadata.instrument_id,
            periods(&node.args)?,
        ),
        "rolling_sum" => rolling_aggregate(
            inputs[0].float()?,
            &metadata.instrument_id,
            periods(&node.args)?,
            min_valid(&node.args)?,
            null_policy,
            Aggregate::Sum,
        ),
        "rolling_mean" => rolling_aggregate(
            inputs[0].float()?,
            &metadata.instrument_id,
            periods(&node.args)?,
            min_valid(&node.args)?,
            null_policy,
            Aggregate::Mean,
        ),
        "rolling_std" => rolling_aggregate(
            inputs[0].float()?,
            &metadata.instrument_id,
            periods(&node.args)?,
            min_valid(&node.args)?,
            null_policy,
            Aggregate::Std,
        ),
        "rolling_min" => rolling_aggregate(
            inputs[0].float()?,
            &metadata.instrument_id,
            periods(&node.args)?,
            min_valid(&node.args)?,
            null_policy,
            Aggregate::Min,
        ),
        "rolling_max" => rolling_aggregate(
            inputs[0].float()?,
            &metadata.instrument_id,
            periods(&node.args)?,
            min_valid(&node.args)?,
            null_policy,
            Aggregate::Max,
        ),
        "rolling_corr" => rolling_corr(
            inputs[0].float()?,
            inputs[1].float()?,
            &metadata.instrument_id,
            periods(&node.args)?,
            min_valid(&node.args)?,
        ),
        "ewm" => ewm(inputs[0].float()?, &metadata.instrument_id, &node.args),
        "zscore_ts" => rolling_zscore(
            inputs[0].float()?,
            &metadata.instrument_id,
            periods(&node.args)?,
            min_valid(&node.args)?,
        ),
        "rank_cs" => Ok(rank_cross_section(inputs[0].float()?, &metadata.event_time)),
        "zscore_cs" => Ok(zscore_cross_section(
            inputs[0].float()?,
            &metadata.event_time,
        )),
        "winsorize_cs" => winsorize_cross_section(
            inputs[0].float()?,
            &metadata.event_time,
            node.args
                .get("lower")
                .and_then(Value::as_f64)
                .unwrap_or(0.01),
            node.args
                .get("upper")
                .and_then(Value::as_f64)
                .unwrap_or(0.99),
        ),
        "group_demean" => Ok(group_demean(
            inputs[0].float()?,
            inputs[1].utf8()?,
            &metadata.event_time,
        )),
        "neutralize_linear" => neutralize_linear(inputs, &metadata.event_time),
        "resample_bar" | "last" | "first" => Ok(inputs[0].clone()),
        "vwap" => vwap(inputs, &metadata.instrument_id, periods(&node.args)?),
        "count" => rolling_count(inputs[0], &metadata.instrument_id, periods(&node.args)?),
        "mid" => binary_numeric(inputs, |bid, ask| Some(bid.midpoint(ask))),
        "spread" => binary_numeric(inputs, |bid, ask| Some(ask - bid)),
        unsupported => Err(BatchError::UnsupportedOperator(unsupported.to_owned())),
    }
}

fn binary_numeric(
    inputs: &[&ColumnValue],
    operation: impl Fn(f64, f64) -> Option<f64>,
) -> Result<ColumnValue, BatchError> {
    let left = inputs[0].float()?;
    let right = inputs[1].float()?;
    Ok(ColumnValue::Float(Arc::new(Float64Array::from_iter(
        left.iter().zip(right.iter()).map(|(left, right)| {
            left.zip(right)
                .and_then(|(left, right)| operation(left, right))
        }),
    ))))
}

fn unary_numeric(
    inputs: &[&ColumnValue],
    operation: impl Fn(f64) -> Option<f64>,
) -> Result<ColumnValue, BatchError> {
    let input = inputs[0].float()?;
    Ok(ColumnValue::Float(Arc::new(Float64Array::from_iter(
        input.iter().map(|value| value.and_then(&operation)),
    ))))
}

fn compare_numeric(
    inputs: &[&ColumnValue],
    operation: impl Fn(f64, f64) -> bool,
) -> Result<ColumnValue, BatchError> {
    let left = inputs[0].float()?;
    let right = inputs[1].float()?;
    Ok(ColumnValue::Bool(Arc::new(BooleanArray::from_iter(
        left.iter()
            .zip(right.iter())
            .map(|(left, right)| left.zip(right).map(|(left, right)| operation(left, right))),
    ))))
}

fn where_value(inputs: &[&ColumnValue]) -> Result<ColumnValue, BatchError> {
    let condition = inputs[0].boolean()?;
    let when_true = inputs[1].float()?;
    let when_false = inputs[2].float()?;
    Ok(ColumnValue::Float(Arc::new(Float64Array::from_iter(
        (0..condition.len()).map(|row| {
            if condition.is_null(row) {
                None
            } else if condition.value(row) {
                (!when_true.is_null(row)).then(|| when_true.value(row))
            } else {
                (!when_false.is_null(row)).then(|| when_false.value(row))
            }
        }),
    ))))
}

fn clip_value(inputs: &[&ColumnValue]) -> Result<ColumnValue, BatchError> {
    let value = inputs[0].float()?;
    let minimum = inputs[1].float()?;
    let maximum = inputs[2].float()?;
    Ok(ColumnValue::Float(Arc::new(Float64Array::from_iter(
        (0..value.len()).map(|row| {
            if value.is_null(row) || minimum.is_null(row) || maximum.is_null(row) {
                None
            } else {
                Some(
                    value
                        .value(row)
                        .clamp(minimum.value(row), maximum.value(row)),
                )
            }
        }),
    ))))
}

fn is_null(inputs: &[&ColumnValue]) -> ColumnValue {
    let values: Vec<bool> = match inputs[0] {
        ColumnValue::Float(array) => (0..array.len()).map(|row| array.is_null(row)).collect(),
        ColumnValue::Bool(array) => (0..array.len()).map(|row| array.is_null(row)).collect(),
        ColumnValue::Utf8(array) => (0..array.len()).map(|row| array.is_null(row)).collect(),
    };
    ColumnValue::Bool(Arc::new(BooleanArray::from(values)))
}

fn coalesce(inputs: &[&ColumnValue]) -> Result<ColumnValue, BatchError> {
    let arrays = inputs
        .iter()
        .map(|input| input.float())
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ColumnValue::Float(Arc::new(Float64Array::from_iter(
        (0..arrays[0].len()).map(|row| {
            arrays
                .iter()
                .find(|array| !array.is_null(row))
                .map(|array| array.value(row))
        }),
    ))))
}

fn lag(
    values: &Float64Array,
    instruments: &UInt64Array,
    periods: usize,
) -> Result<ColumnValue, BatchError> {
    let mut history = BTreeMap::<u64, VecDeque<Option<f64>>>::new();
    let mut output = Vec::with_capacity(values.len());
    for row in 0..values.len() {
        let instrument = instrument_at(instruments, row)?;
        let state = history.entry(instrument).or_default();
        output.push(
            (state.len() >= periods)
                .then(|| state[state.len() - periods])
                .flatten(),
        );
        state.push_back(float_at(values, row));
        if state.len() > periods {
            state.pop_front();
        }
    }
    Ok(ColumnValue::Float(Arc::new(Float64Array::from(output))))
}

fn difference(
    values: &Float64Array,
    instruments: &UInt64Array,
    periods: usize,
    relative: bool,
) -> Result<ColumnValue, BatchError> {
    let ColumnValue::Float(lagged) = lag(values, instruments, periods)? else {
        return Err(BatchError::PlanningInvariant("lag".to_owned()));
    };
    Ok(ColumnValue::Float(Arc::new(Float64Array::from_iter(
        values.iter().zip(lagged.iter()).map(|(current, prior)| {
            current.zip(prior).and_then(|(current, prior)| {
                if relative {
                    (prior != 0.0).then_some(current / prior - 1.0)
                } else {
                    Some(current - prior)
                }
            })
        }),
    ))))
}

fn log_return(
    values: &Float64Array,
    instruments: &UInt64Array,
    periods: usize,
) -> Result<ColumnValue, BatchError> {
    let ColumnValue::Float(lagged) = lag(values, instruments, periods)? else {
        return Err(BatchError::PlanningInvariant("lag".to_owned()));
    };
    Ok(ColumnValue::Float(Arc::new(Float64Array::from_iter(
        values.iter().zip(lagged.iter()).map(|(current, prior)| {
            current.zip(prior).and_then(|(current, prior)| {
                (current > 0.0 && prior > 0.0).then(|| (current / prior).ln())
            })
        }),
    ))))
}

#[derive(Clone, Copy)]
enum Aggregate {
    Sum,
    Mean,
    Std,
    Min,
    Max,
}

fn rolling_aggregate(
    values: &Float64Array,
    instruments: &UInt64Array,
    periods: usize,
    min_valid: usize,
    null_policy: NullPolicy,
    aggregate: Aggregate,
) -> Result<ColumnValue, BatchError> {
    let mut history = BTreeMap::<u64, VecDeque<Option<f64>>>::new();
    let mut output = Vec::with_capacity(values.len());
    for row in 0..values.len() {
        let state = history.entry(instrument_at(instruments, row)?).or_default();
        state.push_back(float_at(values, row));
        if state.len() > periods {
            state.pop_front();
        }
        let valid = state.iter().flatten().copied().collect::<Vec<_>>();
        let null_rejected = null_policy != NullPolicy::SkipWindow && valid.len() != state.len();
        let result = if state.len() < periods || valid.len() < min_valid || null_rejected {
            None
        } else {
            aggregate_values(&valid, aggregate)
        };
        output.push(result);
    }
    Ok(ColumnValue::Float(Arc::new(Float64Array::from(output))))
}

fn aggregate_values(values: &[f64], aggregate: Aggregate) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let sum = values.iter().sum::<f64>();
    match aggregate {
        Aggregate::Sum => Some(sum),
        Aggregate::Mean => Some(sum / values.len() as f64),
        Aggregate::Std => {
            if values.len() < 2 {
                None
            } else {
                let mean = sum / values.len() as f64;
                let variance = values
                    .iter()
                    .map(|value| (value - mean).powi(2))
                    .sum::<f64>()
                    / (values.len() - 1) as f64;
                Some(variance.sqrt())
            }
        }
        Aggregate::Min => values.iter().copied().reduce(f64::min),
        Aggregate::Max => values.iter().copied().reduce(f64::max),
    }
}

fn rolling_corr(
    left: &Float64Array,
    right: &Float64Array,
    instruments: &UInt64Array,
    periods: usize,
    min_valid: usize,
) -> Result<ColumnValue, BatchError> {
    let mut history = BTreeMap::<u64, VecDeque<(Option<f64>, Option<f64>)>>::new();
    let mut output = Vec::with_capacity(left.len());
    for row in 0..left.len() {
        let state = history.entry(instrument_at(instruments, row)?).or_default();
        state.push_back((float_at(left, row), float_at(right, row)));
        if state.len() > periods {
            state.pop_front();
        }
        let pairs = state
            .iter()
            .filter_map(|(left, right)| left.zip(*right))
            .collect::<Vec<_>>();
        output.push(if state.len() < periods || pairs.len() < min_valid {
            None
        } else {
            correlation(&pairs)
        });
    }
    Ok(ColumnValue::Float(Arc::new(Float64Array::from(output))))
}

fn correlation(pairs: &[(f64, f64)]) -> Option<f64> {
    if pairs.len() < 2 {
        return None;
    }
    let count = pairs.len() as f64;
    let mean_left = pairs.iter().map(|pair| pair.0).sum::<f64>() / count;
    let mean_right = pairs.iter().map(|pair| pair.1).sum::<f64>() / count;
    let covariance = pairs
        .iter()
        .map(|pair| (pair.0 - mean_left) * (pair.1 - mean_right))
        .sum::<f64>();
    let variance_left = pairs
        .iter()
        .map(|pair| (pair.0 - mean_left).powi(2))
        .sum::<f64>();
    let variance_right = pairs
        .iter()
        .map(|pair| (pair.1 - mean_right).powi(2))
        .sum::<f64>();
    let denominator = (variance_left * variance_right).sqrt();
    (denominator > 0.0).then_some(covariance / denominator)
}

fn ewm(
    values: &Float64Array,
    instruments: &UInt64Array,
    args: &BTreeMap<String, Value>,
) -> Result<ColumnValue, BatchError> {
    let span = args
        .get("span")
        .or_else(|| args.get("periods"))
        .and_then(Value::as_f64)
        .unwrap_or(10.0);
    if !span.is_finite() || span <= 0.0 {
        return Err(BatchError::InvalidArgument("span"));
    }
    let alpha: f64 = 2.0 / (span + 1.0);
    let mut state = BTreeMap::<u64, f64>::new();
    let mut output = Vec::with_capacity(values.len());
    for row in 0..values.len() {
        let Some(value) = float_at(values, row) else {
            output.push(None);
            continue;
        };
        let current = state
            .entry(instrument_at(instruments, row)?)
            .or_insert(value);
        *current = alpha.mul_add(value, (1.0 - alpha) * *current);
        output.push(Some(*current));
    }
    Ok(ColumnValue::Float(Arc::new(Float64Array::from(output))))
}

fn rolling_zscore(
    values: &Float64Array,
    instruments: &UInt64Array,
    periods: usize,
    min_valid: usize,
) -> Result<ColumnValue, BatchError> {
    let ColumnValue::Float(mean) = rolling_aggregate(
        values,
        instruments,
        periods,
        min_valid,
        NullPolicy::SkipWindow,
        Aggregate::Mean,
    )?
    else {
        return Err(BatchError::PlanningInvariant("rolling_mean".to_owned()));
    };
    let ColumnValue::Float(std) = rolling_aggregate(
        values,
        instruments,
        periods,
        min_valid,
        NullPolicy::SkipWindow,
        Aggregate::Std,
    )?
    else {
        return Err(BatchError::PlanningInvariant("rolling_std".to_owned()));
    };
    Ok(ColumnValue::Float(Arc::new(Float64Array::from_iter(
        (0..values.len()).map(|row| {
            if values.is_null(row) || mean.is_null(row) || std.is_null(row) || std.value(row) == 0.0
            {
                None
            } else {
                Some((values.value(row) - mean.value(row)) / std.value(row))
            }
        }),
    ))))
}

fn cross_section_groups(event_time: &TimestampNanosecondArray) -> BTreeMap<i64, Vec<usize>> {
    let mut groups = BTreeMap::new();
    for row in 0..event_time.len() {
        if !event_time.is_null(row) {
            groups
                .entry(event_time.value(row))
                .or_insert_with(Vec::new)
                .push(row);
        }
    }
    groups
}

fn rank_cross_section(values: &Float64Array, event_time: &TimestampNanosecondArray) -> ColumnValue {
    let mut output = vec![None; values.len()];
    for rows in cross_section_groups(event_time).values() {
        let mut ranked = rows
            .iter()
            .filter(|row| !values.is_null(**row))
            .map(|row| (*row, values.value(*row)))
            .collect::<Vec<_>>();
        ranked.sort_by(|left, right| left.1.total_cmp(&right.1).then(left.0.cmp(&right.0)));
        let denominator = ranked.len().saturating_sub(1) as f64;
        let mut start = 0;
        while start < ranked.len() {
            let mut end = start + 1;
            while end < ranked.len() && ranked[end].1 == ranked[start].1 {
                end += 1;
            }
            let average = if denominator == 0.0 {
                0.5
            } else {
                ((start + end - 1) as f64 / 2.0) / denominator
            };
            for (row, _) in &ranked[start..end] {
                output[*row] = Some(average);
            }
            start = end;
        }
    }
    ColumnValue::Float(Arc::new(Float64Array::from(output)))
}

fn zscore_cross_section(
    values: &Float64Array,
    event_time: &TimestampNanosecondArray,
) -> ColumnValue {
    let mut output = vec![None; values.len()];
    for rows in cross_section_groups(event_time).values() {
        let valid = rows
            .iter()
            .filter(|row| !values.is_null(**row))
            .map(|row| values.value(*row))
            .collect::<Vec<_>>();
        if valid.len() < 2 {
            continue;
        }
        let mean = valid.iter().sum::<f64>() / valid.len() as f64;
        let variance = valid
            .iter()
            .map(|value| (value - mean).powi(2))
            .sum::<f64>()
            / valid.len() as f64;
        let std = variance.sqrt();
        if std == 0.0 {
            continue;
        }
        for row in rows {
            if !values.is_null(*row) {
                output[*row] = Some((values.value(*row) - mean) / std);
            }
        }
    }
    ColumnValue::Float(Arc::new(Float64Array::from(output)))
}

fn winsorize_cross_section(
    values: &Float64Array,
    event_time: &TimestampNanosecondArray,
    lower: f64,
    upper: f64,
) -> Result<ColumnValue, BatchError> {
    if !(0.0..=1.0).contains(&lower) || !(0.0..=1.0).contains(&upper) || lower > upper {
        return Err(BatchError::InvalidArgument("winsorize quantiles"));
    }
    let mut output = vec![None; values.len()];
    for rows in cross_section_groups(event_time).values() {
        let mut valid = rows
            .iter()
            .filter(|row| !values.is_null(**row))
            .map(|row| values.value(*row))
            .collect::<Vec<_>>();
        valid.sort_by(f64::total_cmp);
        if valid.is_empty() {
            continue;
        }
        let last = valid.len() - 1;
        let lower_value = valid[((last as f64 * lower).round() as usize).min(last)];
        let upper_value = valid[((last as f64 * upper).round() as usize).min(last)];
        for row in rows {
            if !values.is_null(*row) {
                output[*row] = Some(values.value(*row).clamp(lower_value, upper_value));
            }
        }
    }
    Ok(ColumnValue::Float(Arc::new(Float64Array::from(output))))
}

fn group_demean(
    values: &Float64Array,
    groups: &StringArray,
    event_time: &TimestampNanosecondArray,
) -> ColumnValue {
    let mut output = vec![None; values.len()];
    for rows in cross_section_groups(event_time).values() {
        let mut sums = BTreeMap::<&str, (f64, usize)>::new();
        for row in rows {
            if !values.is_null(*row) && !groups.is_null(*row) {
                let entry = sums.entry(groups.value(*row)).or_default();
                entry.0 += values.value(*row);
                entry.1 += 1;
            }
        }
        for row in rows {
            if !values.is_null(*row)
                && !groups.is_null(*row)
                && let Some((sum, count)) = sums.get(groups.value(*row))
            {
                output[*row] = Some(values.value(*row) - sum / *count as f64);
            }
        }
    }
    ColumnValue::Float(Arc::new(Float64Array::from(output)))
}

fn neutralize_linear(
    inputs: &[&ColumnValue],
    event_time: &TimestampNanosecondArray,
) -> Result<ColumnValue, BatchError> {
    let target = inputs[0].float()?;
    let features = inputs[1..]
        .iter()
        .map(|input| input.float())
        .collect::<Result<Vec<_>, _>>()?;
    let mut output = vec![None; target.len()];
    for rows in cross_section_groups(event_time).values() {
        let valid_rows = rows
            .iter()
            .copied()
            .filter(|row| {
                !target.is_null(*row) && features.iter().all(|feature| !feature.is_null(*row))
            })
            .collect::<Vec<_>>();
        let columns = features.len() + 1;
        if valid_rows.len() <= columns {
            continue;
        }
        let mut gram = vec![vec![0.0; columns]; columns];
        let mut rhs = vec![0.0; columns];
        for row in &valid_rows {
            let x = std::iter::once(1.0)
                .chain(features.iter().map(|feature| feature.value(*row)))
                .collect::<Vec<_>>();
            let y = target.value(*row);
            for i in 0..columns {
                rhs[i] += x[i] * y;
                for j in 0..columns {
                    gram[i][j] += x[i] * x[j];
                }
            }
        }
        let Some(coefficients) = solve_linear_system(gram, rhs) else {
            continue;
        };
        for row in valid_rows {
            let prediction = coefficients[0]
                + features
                    .iter()
                    .zip(coefficients.iter().skip(1))
                    .map(|(feature, coefficient)| feature.value(row) * coefficient)
                    .sum::<f64>();
            output[row] = Some(target.value(row) - prediction);
        }
    }
    Ok(ColumnValue::Float(Arc::new(Float64Array::from(output))))
}

#[allow(clippy::needless_range_loop)]
fn solve_linear_system(mut matrix: Vec<Vec<f64>>, mut rhs: Vec<f64>) -> Option<Vec<f64>> {
    let size = rhs.len();
    for pivot in 0..size {
        let best = (pivot..size).max_by(|left, right| {
            matrix[*left][pivot]
                .abs()
                .total_cmp(&matrix[*right][pivot].abs())
        })?;
        if matrix[best][pivot].abs() <= 1e-12 {
            return None;
        }
        matrix.swap(pivot, best);
        rhs.swap(pivot, best);
        let divisor = matrix[pivot][pivot];
        for column in pivot..size {
            matrix[pivot][column] /= divisor;
        }
        rhs[pivot] /= divisor;
        for row in 0..size {
            if row == pivot {
                continue;
            }
            let factor = matrix[row][pivot];
            for column in pivot..size {
                matrix[row][column] -= factor * matrix[pivot][column];
            }
            rhs[row] -= factor * rhs[pivot];
        }
    }
    Some(rhs)
}

fn vwap(
    inputs: &[&ColumnValue],
    instruments: &UInt64Array,
    periods: usize,
) -> Result<ColumnValue, BatchError> {
    let price = inputs[0].float()?;
    let quantity = inputs[1].float()?;
    let product =
        Float64Array::from_iter(price.iter().zip(quantity.iter()).map(|(price, quantity)| {
            price
                .zip(quantity)
                .map(|(price, quantity)| price * quantity)
        }));
    let ColumnValue::Float(numerator) = rolling_aggregate(
        &product,
        instruments,
        periods,
        periods,
        NullPolicy::Propagate,
        Aggregate::Sum,
    )?
    else {
        return Err(BatchError::PlanningInvariant("vwap numerator".to_owned()));
    };
    let ColumnValue::Float(denominator) = rolling_aggregate(
        quantity,
        instruments,
        periods,
        periods,
        NullPolicy::Propagate,
        Aggregate::Sum,
    )?
    else {
        return Err(BatchError::PlanningInvariant("vwap denominator".to_owned()));
    };
    binary_numeric(
        &[
            &ColumnValue::Float(numerator),
            &ColumnValue::Float(denominator),
        ],
        |left, right| (right != 0.0).then_some(left / right),
    )
}

fn rolling_count(
    input: &ColumnValue,
    instruments: &UInt64Array,
    periods: usize,
) -> Result<ColumnValue, BatchError> {
    let valid: Vec<bool> = match input {
        ColumnValue::Float(array) => (0..array.len()).map(|row| !array.is_null(row)).collect(),
        ColumnValue::Bool(array) => (0..array.len()).map(|row| !array.is_null(row)).collect(),
        ColumnValue::Utf8(array) => (0..array.len()).map(|row| !array.is_null(row)).collect(),
    };
    let mut history = BTreeMap::<u64, VecDeque<bool>>::new();
    let mut output = Vec::with_capacity(input.len());
    for (row, is_valid) in valid.into_iter().enumerate() {
        let state = history.entry(instrument_at(instruments, row)?).or_default();
        state.push_back(is_valid);
        if state.len() > periods {
            state.pop_front();
        }
        output.push(
            (state.len() == periods).then(|| state.iter().filter(|value| **value).count() as f64),
        );
    }
    Ok(ColumnValue::Float(Arc::new(Float64Array::from(output))))
}

fn periods(args: &BTreeMap<String, Value>) -> Result<usize, BatchError> {
    let value = args
        .get("periods")
        .or_else(|| args.get("window_observations"))
        .and_then(Value::as_u64)
        .unwrap_or(1);
    usize::try_from(value)
        .ok()
        .filter(|value| *value > 0)
        .ok_or(BatchError::InvalidArgument("periods"))
}

fn min_valid(args: &BTreeMap<String, Value>) -> Result<usize, BatchError> {
    args.get("min_valid").map_or_else(
        || periods(args),
        |value: &Value| {
            value
                .as_u64()
                .and_then(|value| usize::try_from(value).ok())
                .filter(|value| *value > 0)
                .ok_or(BatchError::InvalidArgument("min_valid"))
        },
    )
}

fn argument_f64(args: &BTreeMap<String, Value>, name: &'static str) -> Result<f64, BatchError> {
    args.get(name)
        .and_then(Value::as_f64)
        .filter(|value: &f64| value.is_finite())
        .ok_or(BatchError::InvalidArgument(name))
}

fn instrument_at(instruments: &UInt64Array, row: usize) -> Result<u64, BatchError> {
    if instruments.is_null(row) {
        Err(BatchError::NullInstrumentId { row })
    } else {
        Ok(instruments.value(row))
    }
}

fn float_at(values: &Float64Array, row: usize) -> Option<f64> {
    (!values.is_null(row))
        .then(|| values.value(row))
        .filter(|value| value.is_finite())
}

fn build_factor_batch(
    plan: &ExecutionPlan,
    root: &ColumnValue,
    metadata: &ExecutionMetadata,
) -> Result<RecordBatch, BatchError> {
    let values = match root {
        ColumnValue::Float(array) => array.clone(),
        ColumnValue::Bool(array) => Arc::new(Float64Array::from_iter(
            array.iter().map(|value| value.map(f64::from)),
        )),
        ColumnValue::Utf8(_) => return Err(BatchError::UnsupportedRootType),
    };
    let is_valid =
        Arc::new(BooleanArray::from_iter((0..values.len()).map(|row| {
            Some(!values.is_null(row) && values.value(row).is_finite())
        })));
    let mut flags = metadata.quality_flags.values().to_vec();
    for (row, flag) in flags.iter_mut().enumerate().take(values.len()) {
        if !is_valid.value(row) {
            *flag |= COMPUTE_INVALID_FLAG;
        }
    }
    let available_at = Arc::new(
        TimestampNanosecondArray::from_iter(metadata.source_max_available_at.iter().map(|value| {
            value.and_then(|value| value.checked_add(plan.output_available_delay_ns))
        }))
        .with_timezone("UTC"),
    );
    let factor_version = plan.plan_hash.to_string();
    let factor_versions = Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
        factor_version.as_str(),
        metadata.len(),
    )));
    let schema = Arc::new(Schema::new(vec![
        Field::new("factor_version_id", DataType::Utf8, false),
        Field::new("instrument_id", DataType::UInt64, true),
        timestamp_field("event_time"),
        timestamp_field("available_at"),
        Field::new("trading_date", DataType::Date32, false),
        Field::new("value_f64", DataType::Float64, true),
        Field::new("is_valid", DataType::Boolean, false),
        Field::new("quality_flags", DataType::UInt32, false),
        timestamp_field("source_max_available_at"),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            factor_versions as ArrayRef,
            metadata.instrument_id.clone() as ArrayRef,
            metadata.event_time.clone() as ArrayRef,
            available_at as ArrayRef,
            metadata.trading_date.clone() as ArrayRef,
            values as ArrayRef,
            is_valid as ArrayRef,
            Arc::new(UInt32Array::from(flags)) as ArrayRef,
            metadata.source_max_available_at.clone() as ArrayRef,
        ],
    )
    .map_err(BatchError::Arrow)
}

fn timestamp_field(name: &str) -> Field {
    Field::new(
        name,
        DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        false,
    )
}

/// Batch planning, alignment, kernel, or Arrow error.
#[derive(Debug, Error)]
pub enum BatchError {
    #[error("compiled plan failed verification: {0}")]
    Compile(#[from] fh_compiler::CompileError),
    #[error("Arrow operation failed: {0}")]
    Arrow(#[from] ArrowError),
    #[error("at least one input chunk is required")]
    MissingChunks,
    #[error("each chunk requires at least one input alias")]
    MissingInputs,
    #[error("input aliases differ across chunks")]
    ChunkAliasesMismatch,
    #[error("missing input alias '{0}'")]
    MissingInputAlias(String),
    #[error("missing input column '{alias}.{field}'")]
    MissingInputColumn { alias: String, field: String },
    #[error("input '{alias}' has missing or invalid key field '{field}'")]
    MissingOrInvalidKey { alias: String, field: &'static str },
    #[error("aligned input aliases have different row counts")]
    InputRowsMismatch,
    #[error("aligned input keys differ at row {row}")]
    InputKeysMismatch { row: usize },
    #[error("input Arrow type does not match compiled type")]
    InputTypeMismatch,
    #[error("numeric input required")]
    ExpectedNumeric,
    #[error("boolean input required")]
    ExpectedBoolean,
    #[error("UTF-8 group input required")]
    ExpectedUtf8,
    #[error("compiler/batch planning invariant failed at '{0}'")]
    PlanningInvariant(String),
    #[error("operator '{0}' has no batch kernel")]
    UnsupportedOperator(String),
    #[error("invalid operator argument '{0}'")]
    InvalidArgument(&'static str),
    #[error("instrument_id is null at row {row}")]
    NullInstrumentId { row: usize },
    #[error("node '{0}' returned an unexpected row count")]
    OutputLengthMismatch(String),
    #[error("root output type cannot be written to factor_values@1")]
    UnsupportedRootType,
    #[error("row count overflow")]
    RowOverflow,
}

#[cfg(test)]
mod tests {
    use super::*;
    use fh_compiler::FactorCompiler;

    const SPEC: &str = r#"{
        "schema_version":"1.0",
        "name":"momentum_rank",
        "namespace":"research.golden",
        "clock":{"kind":"bar","interval":"1d","phase":"close"},
        "universe_ref":"universe:golden@v1",
        "inputs":[{"alias":"bars","dataset_ref":"dataset:bars_1d@v1","fields":["close_units"]}],
        "parameters":{"periods":{"type":"int","value":1}},
        "expression":{"root":"rank","nodes":[
            {"id":"close","op":"input@1","args":{"source":"bars","field":"close_units"}},
            {"id":"ret","op":"return@1","inputs":["close"],"args":{"periods":"$periods"}},
            {"id":"rank","op":"rank_cs@1","inputs":["ret"]}
        ]},
        "availability":{"decision_delay":"100ns","late_data_policy":"reject"},
        "null_policy":"propagate",
        "output":{"name":"value","dtype":"float64","unit":"dimensionless","domain":"cross_section"}
    }"#;

    fn bars_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("instrument_id", DataType::UInt64, false),
            timestamp_field("event_time"),
            timestamp_field("available_at"),
            Field::new("trading_date", DataType::Date32, false),
            Field::new("close_units", DataType::Int64, true),
            Field::new("high_units", DataType::Int64, true),
            Field::new("low_units", DataType::Int64, true),
            Field::new("volume_units", DataType::Int64, false),
            Field::new("quality_flags", DataType::UInt32, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(UInt64Array::from(vec![1, 2, 3, 1, 2, 3])),
                Arc::new(
                    TimestampNanosecondArray::from(vec![1, 1, 1, 2, 2, 2]).with_timezone("UTC"),
                ),
                Arc::new(
                    TimestampNanosecondArray::from(vec![10, 10, 10, 20, 20, 20])
                        .with_timezone("UTC"),
                ),
                Arc::new(Date32Array::from(vec![1, 1, 1, 2, 2, 2])),
                Arc::new(Int64Array::from(vec![
                    1_000_000_000_i64,
                    2_000_000_000,
                    3_000_000_000,
                    1_200_000_000,
                    1_800_000_000,
                    3_300_000_000,
                ])),
                Arc::new(Int64Array::from(vec![
                    1_100_000_000_i64,
                    2_100_000_000,
                    3_100_000_000,
                    1_300_000_000,
                    1_900_000_000,
                    3_400_000_000,
                ])),
                Arc::new(Int64Array::from(vec![
                    900_000_000_i64,
                    1_900_000_000,
                    2_900_000_000,
                    1_100_000_000,
                    1_700_000_000,
                    3_200_000_000,
                ])),
                Arc::new(Int64Array::from(vec![100_i64, 200, 300, 150, 180, 330])),
                Arc::new(UInt32Array::from(vec![0, 0, 0, 0, 0, 0])),
            ],
        )
        .unwrap()
    }

    fn values(output: &BatchOutput) -> &Float64Array {
        output
            .batch
            .column_by_name("value_f64")
            .unwrap()
            .as_any()
            .downcast_ref()
            .unwrap()
    }

    #[test]
    fn golden_momentum_rank_is_hand_checkable() {
        let plan = FactorCompiler::builtins()
            .unwrap()
            .compile_json(SPEC)
            .unwrap();
        let output = BatchEngine
            .execute(
                &plan,
                &[BatchChunk {
                    inputs: BTreeMap::from([("bars".to_owned(), bars_batch())]),
                }],
            )
            .unwrap();
        let values = values(&output);
        assert!(values.iter().take(3).all(|value| value.is_none()));
        assert_eq!(values.value(3), 1.0);
        assert_eq!(values.value(4), 0.0);
        assert_eq!(values.value(5), 0.5);
        let available = output
            .batch
            .column_by_name("available_at")
            .unwrap()
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap();
        assert_eq!(available.value(5), 120);
    }

    #[test]
    fn chunk_boundaries_do_not_change_rolling_or_cross_section_results() {
        let plan = FactorCompiler::builtins()
            .unwrap()
            .compile_json(SPEC)
            .unwrap();
        let batch = bars_batch();
        let whole = BatchEngine
            .execute(
                &plan,
                &[BatchChunk {
                    inputs: BTreeMap::from([("bars".to_owned(), batch.clone())]),
                }],
            )
            .unwrap();
        let split = BatchEngine
            .execute(
                &plan,
                &[
                    BatchChunk {
                        inputs: BTreeMap::from([("bars".to_owned(), batch.slice(0, 4))]),
                    },
                    BatchChunk {
                        inputs: BTreeMap::from([("bars".to_owned(), batch.slice(4, 2))]),
                    },
                ],
            )
            .unwrap();
        assert_eq!(values(&whole), values(&split));
        assert_eq!(whole.batch, split.batch);
    }

    #[test]
    fn ten_checked_in_golden_factors_compile_and_execute() {
        let source = include_str!("../../../fixtures/factors/golden_specs.json");
        let specs: Vec<Value> = serde_json::from_str(source).unwrap();
        assert_eq!(specs.len(), 10);
        let compiler = FactorCompiler::builtins().unwrap();
        for spec in specs {
            let plan = compiler
                .compile_json(&serde_json::to_string(&spec).unwrap())
                .unwrap();
            let output = BatchEngine
                .execute(
                    &plan,
                    &[BatchChunk {
                        inputs: BTreeMap::from([("bars".to_owned(), bars_batch())]),
                    }],
                )
                .unwrap();
            assert_eq!(output.batch.num_rows(), 6);
            assert_eq!(output.statistics.nodes_evaluated, plan.nodes.len());
        }
    }
}
