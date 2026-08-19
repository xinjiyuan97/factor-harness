use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampNanosecondArray, UInt32Array, UInt64Array,
};
use fh_batch::{
    ArtifactInputs, ArtifactPayload, ArtifactType, BatchChunk, BatchEngine, BatchError,
    publish_artifact,
};
use fh_eval::{
    DateRange, DateValue, EvalError, EvaluationPlan, EvaluationView, Evaluator, FactorObservation,
    GateOperator, HardGate, MetricSpec, MetricVisibility, SamplePolicy, SplitPlan, SplitSegment,
    SplitSegments, TradingDays, WalkForward,
};
use fh_experiment::{
    BeginAttempt, CommitResult, Experiment, ExperimentError, ExperimentState, SqliteExperimentStore,
};
use fh_ir::ResourceRef;
use fh_labels::LabelValue;
use fh_mining::{FeatureRow, ModelFitter};
use fh_types::{ContentHash, TimestampNs};
use serde_json::Value;
use thiserror::Error;

use crate::ResearchMemory;

const NANOS_PER_DAY: i64 = 86_400_000_000_000;

/// Rust-only deterministic executor for offline Agent conformance tests.
///
/// It executes the actual compiled plan on a fixed in-memory daily-bar fixture, publishes a
/// verified artifact, evaluates Rust Evidence, and commits through the normal experiment
/// service. It is explicit opt-in and is not a market-data backtest substitute.
#[derive(Clone, Debug)]
pub struct DeterministicConformanceExecutor {
    workspace: PathBuf,
    memory: ResearchMemory,
}

impl DeterministicConformanceExecutor {
    pub(crate) fn new(workspace: impl Into<PathBuf>, memory: ResearchMemory) -> Self {
        Self {
            workspace: workspace.into(),
            memory,
        }
    }

    pub(crate) fn execute(
        &self,
        store: &SqliteExperimentStore,
        experiment: &Experiment,
    ) -> Result<Experiment, ConformanceExecutorError> {
        if experiment.state == ExperimentState::Succeeded {
            return Ok(experiment.clone());
        }
        let attempt = store.begin_attempt(&BeginAttempt {
            experiment_id: experiment.id,
            actor: "conformance-executor".to_owned(),
            idempotency_key: format!("conformance-attempt:{}", experiment.id),
        })?;
        let output = self.execute_candidate(store, experiment)?;
        let (evidence, labels) = evaluate_output(
            &output,
            experiment.descriptor.view,
            experiment.descriptor.evaluation_plan_hash,
        )?;
        let published = publish_artifact(
            &self.workspace,
            experiment.id,
            attempt.id,
            ArtifactInputs {
                snapshot_manifest_hash: store
                    .get_data_snapshot_set(experiment.descriptor.snapshot_id)?
                    .manifest
                    .manifest_hash,
                plan_hash: experiment.descriptor.plan_hash,
                split_plan_hash: experiment.descriptor.split_plan_hash,
                evaluation_plan_hash: experiment.descriptor.evaluation_plan_hash,
                simulation_policy_hash: experiment.descriptor.simulation_policy_hash,
                engine_build_id: experiment.descriptor.engine_build_id.clone(),
            },
            ArtifactType::ExperimentResult,
            &[
                ArtifactPayload::Parquet {
                    role: "factor_values",
                    file_name: "factor-values.parquet",
                    batch: &output,
                },
                ArtifactPayload::Parquet {
                    role: "labels",
                    file_name: "labels.parquet",
                    batch: &labels,
                },
            ],
        )?;
        Ok(store.commit_result(&CommitResult {
            experiment_id: experiment.id,
            attempt_id: attempt.id,
            artifact_manifest: published.manifest,
            evidence,
            actor: "conformance-executor".to_owned(),
        })?)
    }

    fn execute_candidate(
        &self,
        store: &SqliteExperimentStore,
        experiment: &Experiment,
    ) -> Result<RecordBatch, ConformanceExecutorError> {
        if let Some(model) = store.model_candidate(experiment.descriptor.candidate_id)? {
            self.execute_model(&model, experiment.descriptor.view)
        } else {
            let plan = self
                .memory
                .candidate_plan(experiment.descriptor.candidate_id)?;
            execute_plan(&plan, experiment.descriptor.view)
        }
    }

    fn execute_model(
        &self,
        model: &fh_experiment::ModelCandidate,
        view: EvaluationView,
    ) -> Result<RecordBatch, ConformanceExecutorError> {
        model.model.verify_hash()?;
        let mut component_batches = Vec::with_capacity(model.components.len());
        for component in &model.components {
            let plan = self.memory.candidate_plan(component.candidate_id)?;
            if plan.factor_spec_hash != component.factor_id {
                return Err(ConformanceExecutorError::ModelLineage);
            }
            component_batches.push((component.factor_id, execute_plan(&plan, view)?));
        }
        let first = component_batches
            .first()
            .ok_or(ConformanceExecutorError::ModelLineage)?;
        let instruments = column::<UInt64Array>(&first.1, "instrument_id")?;
        let observations = column::<TimestampNanosecondArray>(&first.1, "event_time")?;
        let keys = (0..first.1.num_rows())
            .map(|row| (instruments.value(row), observations.value(row)))
            .collect::<Vec<_>>();
        let mut rows = (0..first.1.num_rows())
            .map(|row| FeatureRow {
                observation_time: TimestampNs::from_unix_nanos(observations.value(row)),
                features: BTreeMap::new(),
                label: None,
            })
            .collect::<Vec<_>>();
        for (factor_id, batch) in &component_batches {
            let component_instruments = column::<UInt64Array>(batch, "instrument_id")?;
            let component_times = column::<TimestampNanosecondArray>(batch, "event_time")?;
            let values = column::<Float64Array>(batch, "value_f64")?;
            let valid = column::<BooleanArray>(batch, "is_valid")?;
            if batch.num_rows() != keys.len()
                || (0..batch.num_rows()).any(|row| {
                    keys[row] != (component_instruments.value(row), component_times.value(row))
                })
            {
                return Err(ConformanceExecutorError::ModelLineage);
            }
            for (row, feature_row) in rows.iter_mut().enumerate() {
                let value =
                    (valid.value(row) && !values.is_null(row) && values.value(row).is_finite())
                        .then(|| values.value(row));
                feature_row.features.insert(*factor_id, value);
            }
        }
        let predictions = ModelFitter.predict(&model.model, &rows)?;
        let factor_versions: ArrayRef = Arc::new(StringArray::from_iter_values(
            std::iter::repeat_n(model.model.model_hash.to_string(), predictions.len()),
        ));
        let prediction_values: ArrayRef = Arc::new(Float64Array::from_iter_values(
            predictions.iter().map(|prediction| prediction.value),
        ));
        let prediction_valid: ArrayRef = Arc::new(
            predictions
                .iter()
                .map(|prediction| Some(prediction.value.is_finite()))
                .collect::<BooleanArray>(),
        );
        RecordBatch::try_from_iter([
            ("factor_version_id", factor_versions),
            ("instrument_id", array(&first.1, "instrument_id")?),
            ("event_time", array(&first.1, "event_time")?),
            ("available_at", array(&first.1, "available_at")?),
            ("trading_date", array(&first.1, "trading_date")?),
            ("value_f64", prediction_values),
            ("is_valid", prediction_valid),
            ("quality_flags", array(&first.1, "quality_flags")?),
            (
                "source_max_available_at",
                array(&first.1, "source_max_available_at")?,
            ),
        ])
        .map_err(ConformanceExecutorError::Arrow)
    }
}

fn execute_plan(
    plan: &fh_compiler::ExecutionPlan,
    view: EvaluationView,
) -> Result<RecordBatch, ConformanceExecutorError> {
    let (alias, input) = conformance_input(plan, view)?;
    Ok(BatchEngine
        .execute(
            plan,
            &[BatchChunk {
                inputs: BTreeMap::from([(alias, input)]),
            }],
        )?
        .batch)
}

fn conformance_input(
    plan: &fh_compiler::ExecutionPlan,
    view: EvaluationView,
) -> Result<(String, RecordBatch), ConformanceExecutorError> {
    let aliases = plan
        .nodes
        .iter()
        .filter_map(|node| {
            node.input_binding
                .as_ref()
                .map(|binding| binding.alias.clone())
        })
        .collect::<std::collections::BTreeSet<_>>();
    if aliases.len() != 1 {
        return Err(ConformanceExecutorError::RequiresSingleInput);
    }
    let alias = aliases.into_iter().next().unwrap_or_default();
    let fields = plan
        .nodes
        .iter()
        .filter_map(|node| {
            node.input_binding
                .as_ref()
                .map(|binding| binding.field.as_str())
        })
        .collect::<std::collections::BTreeSet<_>>();
    if fields
        .iter()
        .any(|field| !is_supported_fixture_field(field))
    {
        return Err(ConformanceExecutorError::UnsupportedFixtureField);
    }
    let (base_timestamp, base_date32) = view_base(view);
    let mut instruments = Vec::new();
    let mut event_times = Vec::new();
    let mut available_at = Vec::new();
    let mut trading_dates = Vec::new();
    let mut close_units = Vec::new();
    for day in 0_i32..30 {
        for instrument in 1_u32..=3 {
            instruments.push(u64::from(instrument));
            let event_time = base_timestamp + i64::from(day) * NANOS_PER_DAY;
            event_times.push(event_time);
            available_at.push(event_time + 100_000_000);
            trading_dates.push(base_date32 + day);
            close_units
                .push(1_000_000_000_i64 + i64::from(day) * i64::from(instrument) * 10_000_000);
        }
    }
    let instrument: ArrayRef = Arc::new(UInt64Array::from(instruments));
    let event: ArrayRef =
        Arc::new(TimestampNanosecondArray::from(event_times).with_timezone("UTC"));
    let available: ArrayRef =
        Arc::new(TimestampNanosecondArray::from(available_at).with_timezone("UTC"));
    let dates: ArrayRef = Arc::new(Date32Array::from(trading_dates));
    let flags: ArrayRef = Arc::new(UInt32Array::from(vec![0_u32; close_units.len()]));
    let prices: ArrayRef = Arc::new(Int64Array::from(close_units));
    let mut columns = vec![
        ("instrument_id", instrument),
        ("event_time", event),
        ("available_at", available),
        ("trading_date", dates),
        ("quality_flags", flags),
    ];
    for field in fields {
        if !matches!(
            field,
            "instrument_id" | "event_time" | "available_at" | "trading_date" | "quality_flags"
        ) {
            columns.push((field, Arc::clone(&prices)));
        }
    }
    Ok((alias, RecordBatch::try_from_iter(columns)?))
}

fn is_supported_fixture_field(field: &str) -> bool {
    matches!(
        field,
        "instrument_id"
            | "event_time"
            | "available_at"
            | "trading_date"
            | "quality_flags"
            | "open_units"
            | "high_units"
            | "low_units"
            | "close_units"
            | "vwap_units"
            | "bid_price_units"
            | "bid_quantity_units"
            | "ask_price_units"
            | "ask_quantity_units"
            | "price_units"
            | "quantity_units"
    )
}

fn view_base(view: EvaluationView) -> (i64, i32) {
    match view {
        EvaluationView::Exploration => (1_590_969_600_000_000_000, 18_414),
        EvaluationView::Selection => (1_622_505_600_000_000_000, 18_779),
        EvaluationView::LockedTest => (1_654_041_600_000_000_000, 19_144),
    }
}

#[allow(clippy::too_many_lines)]
fn evaluate_output(
    batch: &RecordBatch,
    view: EvaluationView,
    label_version: ContentHash,
) -> Result<(fh_eval::EvidenceBundle, RecordBatch), ConformanceExecutorError> {
    let instruments = column::<UInt64Array>(batch, "instrument_id")?;
    let observations = column::<TimestampNanosecondArray>(batch, "event_time")?;
    let available = column::<TimestampNanosecondArray>(batch, "available_at")?;
    let dates = column::<Date32Array>(batch, "trading_date")?;
    let values = column::<Float64Array>(batch, "value_f64")?;
    let valid = column::<BooleanArray>(batch, "is_valid")?;
    let flags = column::<UInt32Array>(batch, "quality_flags")?;
    let (base_timestamp, _) = view_base(view);
    let mut factors = Vec::new();
    let mut labels = Vec::new();
    for row in 0..batch.num_rows() {
        let value = (!values.is_null(row)).then(|| values.value(row));
        factors.push(FactorObservation {
            instrument_id: instruments.value(row),
            observation_time: fh_types::TimestampNs::from_unix_nanos(observations.value(row)),
            available_at: fh_types::TimestampNs::from_unix_nanos(available.value(row)),
            trading_date: DateValue::from_date32(dates.value(row))?,
            value,
            is_valid: valid.value(row),
            quality_flags: flags.value(row),
        });
        let day = observations.value(row).saturating_sub(base_timestamp) / NANOS_PER_DAY;
        let label_value = 1.0
            + f64::from(i32::try_from(day).unwrap_or(i32::MAX))
                * f64::from(u32::try_from(instruments.value(row)).unwrap_or(u32::MAX))
                * 0.01;
        labels.push(LabelValue {
            instrument_id: instruments.value(row),
            observation_time: fh_types::TimestampNs::from_unix_nanos(observations.value(row)),
            horizon_end: fh_types::TimestampNs::from_unix_nanos(observations.value(row) + 1),
            value_f64: Some(label_value),
            price_basis: "conformance".to_owned(),
            is_censored: false,
            is_valid: true,
            quality_flags: 0,
        });
    }
    let plan = EvaluationPlan {
        schema_version: "1.0".to_owned(),
        name: "conformance".to_owned(),
        label_spec_ref: ResourceRef::parse("label:conformance@v1")?,
        sample_policy: SamplePolicy {
            exclude_quality_flags: vec![],
            minimum_coverage: 1.0,
            minimum_samples: 3,
        },
        metrics: vec![
            MetricSpec {
                id: "ic@1".to_owned(),
                group_by: vec![],
                args: BTreeMap::new(),
            },
            MetricSpec {
                id: "rank_ic@1".to_owned(),
                group_by: vec![],
                args: BTreeMap::new(),
            },
        ],
        robustness: None,
        hard_gates: vec![HardGate {
            metric: "rank_ic@1".to_owned(),
            op: GateOperator::GreaterEqual,
            value: Value::from(0.5),
        }],
    };
    let evidence = Evaluator.evaluate(&plan, &split_plan()?, view, &factors, &labels)?;
    evidence.verify_hash()?;
    let label_versions: ArrayRef = Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
        label_version.to_string(),
        labels.len(),
    )));
    let label_instruments: ArrayRef = Arc::new(UInt64Array::from_iter_values(
        labels.iter().map(|label| label.instrument_id),
    ));
    let label_observations: ArrayRef = Arc::new(
        TimestampNanosecondArray::from_iter_values(
            labels
                .iter()
                .map(|label| label.observation_time.unix_nanos()),
        )
        .with_timezone("UTC"),
    );
    let label_horizons: ArrayRef = Arc::new(
        TimestampNanosecondArray::from_iter_values(
            labels.iter().map(|label| label.horizon_end.unix_nanos()),
        )
        .with_timezone("UTC"),
    );
    let label_values: ArrayRef = Arc::new(
        labels
            .iter()
            .map(|label| label.value_f64)
            .collect::<Float64Array>(),
    );
    let price_basis: ArrayRef = Arc::new(StringArray::from_iter_values(
        labels.iter().map(|label| label.price_basis.as_str()),
    ));
    let censored: ArrayRef = Arc::new(
        labels
            .iter()
            .map(|label| Some(label.is_censored))
            .collect::<BooleanArray>(),
    );
    let label_valid: ArrayRef = Arc::new(
        labels
            .iter()
            .map(|label| Some(label.is_valid))
            .collect::<BooleanArray>(),
    );
    let label_flags: ArrayRef = Arc::new(UInt32Array::from_iter_values(
        labels.iter().map(|label| label.quality_flags),
    ));
    let label_batch = RecordBatch::try_from_iter([
        ("label_version_id", label_versions),
        ("instrument_id", label_instruments),
        ("observation_time", label_observations),
        ("horizon_end", label_horizons),
        ("value_f64", label_values),
        ("price_basis", price_basis),
        ("is_censored", censored),
        ("is_valid", label_valid),
        ("quality_flags", label_flags),
    ])?;
    Ok((evidence, label_batch))
}

fn split_plan() -> Result<SplitPlan, ConformanceExecutorError> {
    Ok(SplitPlan {
        schema_version: "1.0".to_owned(),
        name: "conformance".to_owned(),
        calendar_ref: ResourceRef::parse("calendar:conformance@v1")?,
        segments: SplitSegments {
            exploration: segment("2020-01-01", "2021-01-01", MetricVisibility::FullMetrics)?,
            selection: segment("2021-01-01", "2022-01-01", MetricVisibility::PolicyFiltered)?,
            locked_test: segment("2022-01-01", "2023-01-01", MetricVisibility::ReleaseSummary)?,
        },
        walk_forward: WalkForward {
            enabled: false,
            train_duration: TradingDays::parse("20trading_days")?,
            validation_duration: TradingDays::parse("5trading_days")?,
            step: TradingDays::parse("5trading_days")?,
        },
        purge: TradingDays::parse("1trading_days")?,
        embargo: TradingDays::parse("1trading_days")?,
    })
}

fn segment(
    start: &str,
    end: &str,
    visibility: MetricVisibility,
) -> Result<SplitSegment, ConformanceExecutorError> {
    Ok(SplitSegment {
        ranges: vec![DateRange {
            start: DateValue::parse(start)?,
            end: DateValue::parse(end)?,
        }],
        visibility,
        max_family_accesses: None,
        max_total_accesses: None,
    })
}

fn column<'a, T: 'static>(
    batch: &'a RecordBatch,
    name: &'static str,
) -> Result<&'a T, ConformanceExecutorError> {
    batch
        .column_by_name(name)
        .and_then(|array| array.as_any().downcast_ref::<T>())
        .ok_or(ConformanceExecutorError::MissingOutputColumn(name))
}

fn array(batch: &RecordBatch, name: &'static str) -> Result<ArrayRef, ConformanceExecutorError> {
    batch
        .column_by_name(name)
        .cloned()
        .ok_or(ConformanceExecutorError::MissingOutputColumn(name))
}

/// Deterministic offline executor failure.
#[derive(Debug, Error)]
pub enum ConformanceExecutorError {
    #[error("conformance executor requires exactly one input alias")]
    RequiresSingleInput,
    #[error("conformance executor does not provide one of the requested fixture fields")]
    UnsupportedFixtureField,
    #[error("conformance output is missing column '{0}'")]
    MissingOutputColumn(&'static str),
    #[error("Arrow conformance fixture failed: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error("batch execution failed: {0}")]
    Batch(#[from] BatchError),
    #[error("evaluation failed: {0}")]
    Evaluation(#[from] EvalError),
    #[error("IR resource reference failed: {0}")]
    Ir(#[from] fh_ir::IrError),
    #[error("artifact publication failed: {0}")]
    Artifact(#[from] fh_batch::ArtifactError),
    #[error("experiment transition failed: {0}")]
    Experiment(#[from] ExperimentError),
    #[error("research memory failed: {0}")]
    Memory(#[from] crate::MemoryError),
    #[error("combination model execution failed: {0}")]
    Model(#[from] fh_mining::MiningError),
    #[error("combination model component lineage is missing or misaligned")]
    ModelLineage,
}
