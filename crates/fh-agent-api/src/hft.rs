use std::{collections::BTreeMap, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampNanosecondArray, UInt32Array, UInt64Array,
};
use fh_batch::{ArtifactInputs, ArtifactPayload, ArtifactType, BatchChunk, BatchEngine};
use fh_eval::{EvaluationView, GateResult, MetricResult};
use fh_experiment::{
    BeginAttempt, BudgetAmounts, CommitResult, Experiment, ExperimentState, SqliteExperimentStore,
};
use fh_labels::{
    LabelClock, LabelDirection, LabelEngine, LabelSpec, LabelValue, observations_from_replay,
};
use fh_replay::{
    AggressorSide, MarketEvent, QuoteCondition, ReplayCheckpoint, ReplayDiagnostic, ReplayEmission,
    ReplayEngine, ReplayEvent, ReplayPolicy, ReplaySession, TradeType,
};
use fh_sim::{OrderRequest, OrderSide, OrderType, SimulationEngine, SimulationPolicy, TimeInForce};
use fh_types::{
    CanonicalJsonError, ContentHash, ObjectId, TimestampNs, canonical_json_bytes,
    hash_canonical_json,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{MemoryError, ResearchMemory};

/// Policy-owned full replay recipe. Market rows and time/cost rules never enter an Agent request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HftReplayPlan {
    pub resource_ref: String,
    pub replay_policy: ReplayPolicy,
    pub sessions: Vec<ReplaySession>,
    pub events: Vec<ReplayEvent>,
    pub label_spec: LabelSpec,
    pub label_direction: Option<LabelDirection>,
    pub minimum_label_coverage: f64,
    pub minimum_absolute_correlation: f64,
    pub minimum_quality_rate: f64,
    pub split_plan_hash: ContentHash,
    pub engine_build_id: String,
    pub reserve: BudgetAmounts,
}

impl HftReplayPlan {
    pub(crate) fn validate(&self) -> Result<(), HftError> {
        if !valid_ref(&self.resource_ref, "replay:")
            || self.events.is_empty()
            || self.sessions.is_empty()
            || self.engine_build_id.is_empty()
            || self.label_spec.clock != LabelClock::Event
            || !unit_interval(self.minimum_label_coverage)
            || !unit_interval(self.minimum_absolute_correlation)
            || !unit_interval(self.minimum_quality_rate)
        {
            return Err(HftError::InvalidReplayPlan);
        }
        self.replay_policy.validate()?;
        self.label_spec.validate()?;
        ReplayEngine::new(self.replay_policy.clone(), self.sessions.clone())?;
        Ok(())
    }

    pub(crate) fn content_hash(&self) -> Result<ContentHash, HftError> {
        self.validate()?;
        Ok(hash_canonical_json(self)?)
    }

    pub(crate) fn replay_configuration_hash(&self) -> Result<ContentHash, HftError> {
        Ok(
            ReplayEngine::new(self.replay_policy.clone(), self.sessions.clone())?
                .checkpoint()?
                .configuration_hash,
        )
    }
}

/// Policy-owned conversion from trusted factor rows into simulated orders.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalOrderPolicy {
    pub absolute_signal_threshold: f64,
    pub quantity_units: i64,
    pub maximum_orders: u32,
    pub time_in_force: TimeInForce,
}

impl SignalOrderPolicy {
    fn validate(&self, simulation: &SimulationPolicy) -> Result<(), HftError> {
        if !self.absolute_signal_threshold.is_finite()
            || self.absolute_signal_threshold < 0.0
            || self.quantity_units <= 0
            || self.quantity_units % simulation.lot_size_units != 0
            || self.maximum_orders == 0
        {
            return Err(HftError::InvalidSignalOrderPolicy);
        }
        Ok(())
    }
}

/// Policy-owned full simulation recipe and execution promotion gates.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HftSimulationPlan {
    pub resource_ref: String,
    pub replay_plan_ref: String,
    pub simulation_policy: SimulationPolicy,
    pub signal_orders: SignalOrderPolicy,
    pub minimum_fill_ratio: f64,
    pub maximum_turnover: f64,
    pub maximum_fee_rate: f64,
    pub maximum_slippage_bps: f64,
    pub maximum_adverse_selection_bps: f64,
    pub minimum_capacity_notional_units: i128,
    pub split_plan_hash: ContentHash,
    pub engine_build_id: String,
    pub reserve: BudgetAmounts,
}

impl HftSimulationPlan {
    pub(crate) fn validate(&self, replay: &HftReplayPlan) -> Result<(), HftError> {
        if !valid_ref(&self.resource_ref, "simulation:")
            || self.replay_plan_ref != replay.resource_ref
            || self.engine_build_id.is_empty()
            || !unit_interval(self.minimum_fill_ratio)
            || !non_negative_finite(self.maximum_turnover)
            || !non_negative_finite(self.maximum_fee_rate)
            || !non_negative_finite(self.maximum_slippage_bps)
            || !non_negative_finite(self.maximum_adverse_selection_bps)
            || self.minimum_capacity_notional_units < 0
        {
            return Err(HftError::InvalidSimulationPlan);
        }
        self.simulation_policy.validate()?;
        self.signal_orders.validate(&self.simulation_policy)?;
        if self.simulation_policy.replay_configuration_hash != replay.replay_configuration_hash()? {
            return Err(HftError::ReplaySimulationBinding);
        }
        Ok(())
    }

    pub(crate) fn content_hash(&self, replay: &HftReplayPlan) -> Result<ContentHash, HftError> {
        self.validate(replay)?;
        Ok(hash_canonical_json(self)?)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct HftReplayResult {
    pub experiment_id: ObjectId,
    pub evidence_id: ObjectId,
    pub artifact_manifest_hash: ContentHash,
    pub replay_configuration_hash: ContentHash,
    pub processed_events: u64,
    pub emission_count: u64,
    pub label_count: u64,
    pub valid_samples: u64,
    pub correlation: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct HftSimulationResult {
    pub experiment_id: ObjectId,
    pub evidence_id: ObjectId,
    pub artifact_manifest_hash: ContentHash,
    pub replay_evidence_id: ObjectId,
    pub order_count: u64,
    pub fill_count: u64,
    pub metrics: fh_sim::SimulationMetrics,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct ReplayLineage {
    source_batch_evidence_id: ObjectId,
    source_batch_manifest_hash: ContentHash,
    replay_plan_hash: ContentHash,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct SimulationLineage {
    source_replay_evidence_id: ObjectId,
    source_replay_manifest_hash: ContentHash,
    factor_values_hash: ContentHash,
    replay_configuration_hash: ContentHash,
    simulation_plan_hash: ContentHash,
}

#[allow(clippy::too_many_lines)]
pub(crate) fn execute_replay(
    store: &SqliteExperimentStore,
    memory: &ResearchMemory,
    experiment: &Experiment,
    plan: &HftReplayPlan,
    source_batch_evidence_id: ObjectId,
) -> Result<HftReplayResult, HftError> {
    plan.validate()?;
    if experiment.state == ExperimentState::Succeeded {
        let mut result: HftReplayResult =
            store.read_verified_json(experiment.id, "replay_summary")?;
        result.evidence_id = experiment
            .evidence_id
            .ok_or(HftError::MissingCommittedEvidence)?;
        result.artifact_manifest_hash = experiment
            .artifact_manifest_hash
            .ok_or(HftError::MissingCommittedEvidence)?;
        return Ok(result);
    }
    let source = trusted_source_evidence(
        store,
        experiment,
        source_batch_evidence_id,
        "factor_values",
        &["rank_ic@1"],
    )?;
    let source_manifest = store.verified_artifact_manifest(source.experiment_id)?;
    let source_manifest_hash = source_manifest
        .manifest_hash
        .ok_or(HftError::MissingArtifactIdentity)?;
    let attempt = store.begin_attempt(&BeginAttempt {
        experiment_id: experiment.id,
        actor: "hft-replay-executor".to_owned(),
        idempotency_key: format!("hft-replay-attempt:{}", experiment.id),
    })?;
    let (emissions, diagnostics, checkpoint) = replay_market(plan)?;
    let observations = observations_from_replay(&emissions, &plan.sessions)?;
    let labels = match plan.label_direction {
        Some(direction) => {
            LabelEngine.compute_directional(&plan.label_spec, &observations, direction)?
        }
        None => LabelEngine.compute(&plan.label_spec, &observations)?,
    };
    let candidate_plan = memory.candidate_plan(experiment.descriptor.candidate_id)?;
    let input = replay_factor_input(&candidate_plan, plan, &emissions)?;
    let factor_output = BatchEngine
        .execute(
            &candidate_plan,
            &[BatchChunk {
                inputs: BTreeMap::from([(input.0, input.1)]),
            }],
        )?
        .batch;
    let analysis = analyze_replay_output(&factor_output, &labels, &emissions)?;
    let replay_plan_hash = plan.content_hash()?;
    let replay_configuration_hash = checkpoint.configuration_hash;
    let lineage = ReplayLineage {
        source_batch_evidence_id,
        source_batch_manifest_hash: source_manifest_hash,
        replay_plan_hash,
    };
    let lineage_bytes = canonical_json_bytes(&lineage)?;
    let emission_bytes = canonical_json_bytes(&emissions)?;
    let diagnostic_bytes = canonical_json_bytes(&diagnostics)?;
    let checkpoint_bytes = canonical_json_bytes(&checkpoint)?;
    let label_bytes = canonical_json_bytes(&labels)?;
    let mut summary = HftReplayResult {
        experiment_id: experiment.id,
        evidence_id: ObjectId::new(),
        artifact_manifest_hash: ContentHash::digest(b"staged-replay-manifest"),
        replay_configuration_hash,
        processed_events: checkpoint.processed_events,
        emission_count: usize_u64(emissions.len())?,
        label_count: usize_u64(labels.len())?,
        valid_samples: analysis.valid_samples,
        correlation: analysis.correlation,
    };
    // Summary is rewritten with server identities after commit; the staged copy intentionally
    // excludes those circular identities and is used only for idempotent response recovery.
    let summary_bytes = canonical_json_bytes(&summary)?;
    let published = store.publish_artifact(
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
            simulation_policy_hash: None,
            engine_build_id: experiment.descriptor.engine_build_id.clone(),
        },
        ArtifactType::ExperimentResult,
        &[
            ArtifactPayload::Parquet {
                role: "factor_values",
                file_name: "replay-factor-values.parquet",
                batch: &factor_output,
            },
            ArtifactPayload::Json {
                role: "replay_emissions",
                file_name: "replay-emissions.json",
                bytes: &emission_bytes,
            },
            ArtifactPayload::Json {
                role: "replay_diagnostics",
                file_name: "replay-diagnostics.json",
                bytes: &diagnostic_bytes,
            },
            ArtifactPayload::Json {
                role: "replay_checkpoint",
                file_name: "replay-checkpoint.json",
                bytes: &checkpoint_bytes,
            },
            ArtifactPayload::Json {
                role: "high_frequency_labels",
                file_name: "high-frequency-labels.json",
                bytes: &label_bytes,
            },
            ArtifactPayload::Json {
                role: "replay_lineage",
                file_name: "replay-lineage.json",
                bytes: &lineage_bytes,
            },
            ArtifactPayload::Json {
                role: "replay_summary",
                file_name: "replay-summary.json",
                bytes: &summary_bytes,
            },
        ],
    )?;
    let evidence = fh_eval::EvidenceBundle::from_executor_facts(
        EvaluationView::Exploration,
        analysis.attempted_samples,
        analysis.valid_samples,
        analysis.coverage,
        vec![
            metric(
                "replay_label_coverage@1",
                Some(analysis.coverage),
                analysis.valid_samples,
            ),
            metric(
                "replay_prediction_correlation@1",
                analysis.correlation,
                analysis.valid_samples,
            ),
            metric(
                "replay_quality_rate@1",
                Some(analysis.quality_rate),
                usize_u64(emissions.len())?,
            ),
            metric("replay_determinism@1", Some(1.0), 1),
        ],
        vec![
            gate(
                "replay_label_coverage@1",
                analysis.coverage >= plan.minimum_label_coverage,
            ),
            gate(
                "replay_prediction_correlation@1",
                analysis
                    .correlation
                    .is_some_and(|value| value.abs() >= plan.minimum_absolute_correlation),
            ),
            gate(
                "replay_quality_rate@1",
                analysis.quality_rate >= plan.minimum_quality_rate,
            ),
            gate("replay_determinism@1", true),
        ],
        Vec::new(),
    )?;
    let succeeded = store.commit_result(&CommitResult {
        experiment_id: experiment.id,
        attempt_id: attempt.id,
        artifact_manifest: published.manifest,
        evidence,
        actor: "hft-replay-executor".to_owned(),
    })?;
    summary.evidence_id = succeeded
        .evidence_id
        .ok_or(HftError::MissingCommittedEvidence)?;
    summary.artifact_manifest_hash = succeeded
        .artifact_manifest_hash
        .ok_or(HftError::MissingCommittedEvidence)?;
    Ok(summary)
}

#[allow(clippy::too_many_lines)]
pub(crate) fn execute_simulation(
    store: &SqliteExperimentStore,
    experiment: &Experiment,
    replay_plan: &HftReplayPlan,
    plan: &HftSimulationPlan,
    replay_evidence_id: ObjectId,
) -> Result<HftSimulationResult, HftError> {
    plan.validate(replay_plan)?;
    if experiment.state == ExperimentState::Succeeded {
        let mut result: HftSimulationResult =
            store.read_verified_json(experiment.id, "simulation_summary")?;
        result.evidence_id = experiment
            .evidence_id
            .ok_or(HftError::MissingCommittedEvidence)?;
        result.artifact_manifest_hash = experiment
            .artifact_manifest_hash
            .ok_or(HftError::MissingCommittedEvidence)?;
        return Ok(result);
    }
    let source = trusted_source_evidence(
        store,
        experiment,
        replay_evidence_id,
        "replay_checkpoint",
        &["replay_determinism@1", "replay_label_coverage@1"],
    )?;
    let source_manifest = store.verified_artifact_manifest(source.experiment_id)?;
    let source_manifest_hash = source_manifest
        .manifest_hash
        .ok_or(HftError::MissingArtifactIdentity)?;
    let factor_values_hash = source_manifest
        .outputs
        .iter()
        .find(|output| output.role == "factor_values")
        .map(|output| output.content_hash)
        .ok_or(HftError::MissingArtifactIdentity)?;
    let emissions: Vec<ReplayEmission> =
        store.read_verified_json(source.experiment_id, "replay_emissions")?;
    let checkpoint: ReplayCheckpoint =
        store.read_verified_json(source.experiment_id, "replay_checkpoint")?;
    checkpoint.verify_hash()?;
    let factors = store.read_verified_parquet(source.experiment_id, "factor_values")?;
    let orders = signal_orders(&factors, &plan.signal_orders)?;
    let simulation = SimulationEngine.simulate(
        &plan.simulation_policy,
        checkpoint.configuration_hash,
        &emissions,
        &replay_plan.sessions,
        &orders,
        &[],
    )?;
    let attempt = store.begin_attempt(&BeginAttempt {
        experiment_id: experiment.id,
        actor: "hft-simulation-executor".to_owned(),
        idempotency_key: format!("hft-simulation-attempt:{}", experiment.id),
    })?;
    let simulation_plan_hash = plan.content_hash(replay_plan)?;
    let lineage = SimulationLineage {
        source_replay_evidence_id: replay_evidence_id,
        source_replay_manifest_hash: source_manifest_hash,
        factor_values_hash,
        replay_configuration_hash: checkpoint.configuration_hash,
        simulation_plan_hash,
    };
    let lineage_bytes = canonical_json_bytes(&lineage)?;
    let simulation_bytes = canonical_json_bytes(&simulation)?;
    let mut summary = HftSimulationResult {
        experiment_id: experiment.id,
        evidence_id: ObjectId::new(),
        artifact_manifest_hash: ContentHash::digest(b"staged-simulation-manifest"),
        replay_evidence_id,
        order_count: usize_u64(orders.len())?,
        fill_count: usize_u64(simulation.fills.len())?,
        metrics: simulation.metrics.clone(),
    };
    let summary_bytes = canonical_json_bytes(&summary)?;
    let published = store.publish_artifact(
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
            ArtifactPayload::Json {
                role: "simulation_result",
                file_name: "simulation-result.json",
                bytes: &simulation_bytes,
            },
            ArtifactPayload::Json {
                role: "simulation_lineage",
                file_name: "simulation-lineage.json",
                bytes: &lineage_bytes,
            },
            ArtifactPayload::Json {
                role: "simulation_summary",
                file_name: "simulation-summary.json",
                bytes: &summary_bytes,
            },
        ],
    )?;
    let metrics = &simulation.metrics;
    let sample_count = usize_u64(simulation.fills.len())?;
    let evidence = fh_eval::EvidenceBundle::from_executor_facts(
        EvaluationView::Exploration,
        summary.order_count,
        metrics.filled_orders,
        metrics.fill_ratio,
        vec![
            metric(
                "execution_fill_ratio@1",
                Some(metrics.fill_ratio),
                summary.order_count,
            ),
            metric("execution_turnover@1", Some(metrics.turnover), sample_count),
            metric(
                "execution_fee_rate@1",
                metrics.fee_rate.map(f64::abs),
                sample_count,
            ),
            metric(
                "execution_slippage_bps@1",
                metrics.mean_slippage_bps,
                sample_count,
            ),
            metric(
                "execution_adverse_selection_bps@1",
                metrics.adverse_selection_bps,
                sample_count,
            ),
            metric(
                "execution_capacity_notional@1",
                Some(i128_f64(metrics.capacity_notional_units)),
                sample_count,
            ),
            metric("execution_replay_bound@1", Some(1.0), 1),
        ],
        vec![
            gate(
                "execution_fill_ratio@1",
                metrics.fill_ratio >= plan.minimum_fill_ratio,
            ),
            gate(
                "execution_turnover@1",
                metrics.turnover <= plan.maximum_turnover,
            ),
            gate(
                "execution_fee_rate@1",
                metrics
                    .fee_rate
                    .is_some_and(|value| value.abs() <= plan.maximum_fee_rate),
            ),
            gate(
                "execution_slippage_bps@1",
                metrics
                    .mean_slippage_bps
                    .is_some_and(|value| value <= plan.maximum_slippage_bps),
            ),
            gate(
                "execution_adverse_selection_bps@1",
                metrics
                    .adverse_selection_bps
                    .is_some_and(|value| value <= plan.maximum_adverse_selection_bps),
            ),
            gate(
                "execution_capacity_notional@1",
                metrics.capacity_notional_units >= plan.minimum_capacity_notional_units,
            ),
            gate("execution_replay_bound@1", true),
        ],
        Vec::new(),
    )?;
    let succeeded = store.commit_result(&CommitResult {
        experiment_id: experiment.id,
        attempt_id: attempt.id,
        artifact_manifest: published.manifest,
        evidence,
        actor: "hft-simulation-executor".to_owned(),
    })?;
    summary.evidence_id = succeeded
        .evidence_id
        .ok_or(HftError::MissingCommittedEvidence)?;
    summary.artifact_manifest_hash = succeeded
        .artifact_manifest_hash
        .ok_or(HftError::MissingCommittedEvidence)?;
    Ok(summary)
}

struct ReplayAnalysis {
    attempted_samples: u64,
    valid_samples: u64,
    coverage: f64,
    correlation: Option<f64>,
    quality_rate: f64,
}

fn analyze_replay_output(
    batch: &RecordBatch,
    labels: &[LabelValue],
    emissions: &[ReplayEmission],
) -> Result<ReplayAnalysis, HftError> {
    let instruments = column::<UInt64Array>(batch, "instrument_id")?;
    let times = column::<TimestampNanosecondArray>(batch, "event_time")?;
    let values = column::<Float64Array>(batch, "value_f64")?;
    let valid = column::<BooleanArray>(batch, "is_valid")?;
    let label_index = labels
        .iter()
        .map(|label| ((label.instrument_id, label.observation_time), label))
        .collect::<BTreeMap<_, _>>();
    let mut pairs = Vec::new();
    for row in 0..batch.num_rows() {
        let key = (
            instruments.value(row),
            TimestampNs::from_unix_nanos(times.value(row)),
        );
        let Some(label) = label_index.get(&key) else {
            continue;
        };
        if valid.value(row)
            && !values.is_null(row)
            && values.value(row).is_finite()
            && label.is_valid
            && label.value_f64.is_some_and(f64::is_finite)
        {
            pairs.push((values.value(row), label.value_f64.unwrap_or_default()));
        }
    }
    let attempted_samples = usize_u64(batch.num_rows())?;
    let valid_samples = usize_u64(pairs.len())?;
    let coverage = ratio_u64(valid_samples, attempted_samples);
    let clean_emissions = usize_u64(
        emissions
            .iter()
            .filter(|emission| emission.quality_flags == 0)
            .count(),
    )?;
    Ok(ReplayAnalysis {
        attempted_samples,
        valid_samples,
        coverage,
        correlation: pearson(&pairs),
        quality_rate: ratio_u64(clean_emissions, usize_u64(emissions.len())?),
    })
}

fn replay_market(
    plan: &HftReplayPlan,
) -> Result<(Vec<ReplayEmission>, Vec<ReplayDiagnostic>, ReplayCheckpoint), HftError> {
    let mut engine = ReplayEngine::new(plan.replay_policy.clone(), plan.sessions.clone())?;
    let mut emissions = Vec::new();
    let mut diagnostics = Vec::new();
    for event in &plan.events {
        let step = engine.ingest(event.clone())?;
        emissions.extend(step.emissions);
        diagnostics.extend(step.diagnostics);
    }
    let step = engine.finish()?;
    emissions.extend(step.emissions);
    diagnostics.extend(step.diagnostics);
    let checkpoint = engine.checkpoint()?;
    Ok((emissions, diagnostics, checkpoint))
}

fn replay_factor_input(
    candidate_plan: &fh_compiler::ExecutionPlan,
    replay_plan: &HftReplayPlan,
    emissions: &[ReplayEmission],
) -> Result<(String, RecordBatch), HftError> {
    let bindings = candidate_plan
        .nodes
        .iter()
        .filter_map(|node| node.input_binding.as_ref())
        .map(|binding| (binding.alias.clone(), binding.dataset_ref.to_string()))
        .collect::<std::collections::BTreeSet<_>>();
    if bindings.len() != 1 {
        return Err(HftError::UnsupportedReplayInput);
    }
    let (alias, dataset) = bindings
        .into_iter()
        .next()
        .ok_or(HftError::UnsupportedReplayInput)?;
    let emission_index = emissions
        .iter()
        .map(|emission| (emission.event_hash, emission))
        .collect::<BTreeMap<_, _>>();
    let mut rows = replay_plan
        .events
        .iter()
        .filter(|event| {
            matches!(
                (&event.event, dataset.as_str()),
                (MarketEvent::Quote(_), "dataset:quotes@v1")
                    | (MarketEvent::Trade(_), "dataset:trades@v1")
            )
        })
        .map(|event| {
            let hash = hash_canonical_json(event)?;
            let emission = emission_index
                .get(&hash)
                .copied()
                .ok_or(HftError::MissingReplayEmission(hash))?;
            Ok((event, emission))
        })
        .collect::<Result<Vec<_>, HftError>>()?;
    rows.sort_by_key(|(_, emission)| emission.replay_key.clone());
    if rows.is_empty() {
        return Err(HftError::UnsupportedReplayInput);
    }
    let batch = match dataset.as_str() {
        "dataset:quotes@v1" => quote_batch(&rows)?,
        "dataset:trades@v1" => trade_batch(&rows)?,
        _ => return Err(HftError::UnsupportedReplayInput),
    };
    Ok((alias, batch))
}

#[allow(clippy::too_many_lines)]
fn quote_batch(rows: &[(&ReplayEvent, &ReplayEmission)]) -> Result<RecordBatch, HftError> {
    let quote = |row: usize| match &rows[row].0.event {
        MarketEvent::Quote(value) => Some(value),
        MarketEvent::Trade(_) => None,
    };
    let common = common_arrays(rows);
    Ok(RecordBatch::try_from_iter([
        ("instrument_id", common.instrument_id),
        ("event_time", common.event_time),
        ("available_at", common.available_at),
        ("trading_date", common.trading_date),
        ("quality_flags", common.quality_flags),
        ("channel_id", common.channel_id),
        ("sequence", common.sequence),
        ("venue", common.venue),
        ("source_id", common.source_id),
        ("source_record_id", common.source_record_id),
        (
            "bid_price_units",
            Arc::new(
                (0..rows.len())
                    .map(|row| quote(row).and_then(|value| value.bid_price_units))
                    .collect::<Int64Array>(),
            ),
        ),
        (
            "bid_quantity_units",
            Arc::new(
                (0..rows.len())
                    .map(|row| quote(row).and_then(|value| value.bid_quantity_units))
                    .collect::<Int64Array>(),
            ),
        ),
        (
            "ask_price_units",
            Arc::new(
                (0..rows.len())
                    .map(|row| quote(row).and_then(|value| value.ask_price_units))
                    .collect::<Int64Array>(),
            ),
        ),
        (
            "ask_quantity_units",
            Arc::new(
                (0..rows.len())
                    .map(|row| quote(row).and_then(|value| value.ask_quantity_units))
                    .collect::<Int64Array>(),
            ),
        ),
        (
            "quote_condition",
            Arc::new(StringArray::from_iter_values((0..rows.len()).map(|row| {
                quote_condition(
                    quote(row).map_or(QuoteCondition::Indicative, |value| value.quote_condition),
                )
            }))),
        ),
    ])?)
}

#[allow(clippy::too_many_lines)]
fn trade_batch(rows: &[(&ReplayEvent, &ReplayEmission)]) -> Result<RecordBatch, HftError> {
    let trade = |row: usize| match &rows[row].0.event {
        MarketEvent::Trade(value) => Some(value),
        MarketEvent::Quote(_) => None,
    };
    let common = common_arrays(rows);
    Ok(RecordBatch::try_from_iter([
        ("instrument_id", common.instrument_id),
        ("event_time", common.event_time),
        ("available_at", common.available_at),
        ("trading_date", common.trading_date),
        ("quality_flags", common.quality_flags),
        ("channel_id", common.channel_id),
        ("sequence", common.sequence),
        ("venue", common.venue),
        ("source_id", common.source_id),
        ("source_record_id", common.source_record_id),
        (
            "trade_id",
            Arc::new(
                (0..rows.len())
                    .map(|row| trade(row).and_then(|value| value.trade_id.as_deref()))
                    .collect::<StringArray>(),
            ),
        ),
        (
            "price_units",
            Arc::new(Int64Array::from_iter_values(
                (0..rows.len()).map(|row| trade(row).map_or(0, |value| value.price_units)),
            )),
        ),
        (
            "quantity_units",
            Arc::new(Int64Array::from_iter_values(
                (0..rows.len()).map(|row| trade(row).map_or(0, |value| value.quantity_units)),
            )),
        ),
        (
            "aggressor_side",
            Arc::new(StringArray::from_iter_values((0..rows.len()).map(|row| {
                aggressor_side(
                    trade(row).map_or(AggressorSide::Unknown, |value| value.aggressor_side),
                )
            }))),
        ),
        (
            "trade_type",
            Arc::new(StringArray::from_iter_values((0..rows.len()).map(|row| {
                trade_type(trade(row).map_or(TradeType::Correction, |value| value.trade_type))
            }))),
        ),
        (
            "is_cancelled",
            Arc::new(
                (0..rows.len())
                    .map(|row| Some(trade(row).is_some_and(|value| value.is_cancelled)))
                    .collect::<BooleanArray>(),
            ),
        ),
    ])?)
}

struct CommonArrays {
    instrument_id: ArrayRef,
    event_time: ArrayRef,
    available_at: ArrayRef,
    trading_date: ArrayRef,
    quality_flags: ArrayRef,
    channel_id: ArrayRef,
    sequence: ArrayRef,
    venue: ArrayRef,
    source_id: ArrayRef,
    source_record_id: ArrayRef,
}

fn common_arrays(rows: &[(&ReplayEvent, &ReplayEmission)]) -> CommonArrays {
    CommonArrays {
        instrument_id: Arc::new(UInt64Array::from_iter_values(
            rows.iter().map(|(event, _)| event.instrument_id),
        )),
        event_time: Arc::new(
            TimestampNanosecondArray::from_iter_values(
                rows.iter().map(|(event, _)| event.event_time.unix_nanos()),
            )
            .with_timezone("UTC"),
        ),
        available_at: Arc::new(
            TimestampNanosecondArray::from_iter_values(
                rows.iter()
                    .map(|(_, emission)| emission.available_at.unix_nanos()),
            )
            .with_timezone("UTC"),
        ),
        trading_date: Arc::new(Date32Array::from_iter_values(
            rows.iter().map(|(event, _)| event.trading_date),
        )),
        quality_flags: Arc::new(UInt32Array::from_iter_values(
            rows.iter().map(|(_, emission)| emission.quality_flags),
        )),
        channel_id: Arc::new(
            rows.iter()
                .map(|(event, _)| event.channel_id)
                .collect::<UInt32Array>(),
        ),
        sequence: Arc::new(
            rows.iter()
                .map(|(event, _)| event.sequence)
                .collect::<UInt64Array>(),
        ),
        venue: Arc::new(StringArray::from_iter_values(
            rows.iter().map(|(event, _)| event.venue.as_str()),
        )),
        source_id: Arc::new(StringArray::from_iter_values(
            rows.iter().map(|(event, _)| event.source_id.as_str()),
        )),
        source_record_id: Arc::new(
            rows.iter()
                .map(|(event, _)| event.source_record_id.as_deref())
                .collect::<StringArray>(),
        ),
    }
}

fn signal_orders(
    batch: &RecordBatch,
    policy: &SignalOrderPolicy,
) -> Result<Vec<OrderRequest>, HftError> {
    let instruments = column::<UInt64Array>(batch, "instrument_id")?;
    let available = column::<TimestampNanosecondArray>(batch, "available_at")?;
    let values = column::<Float64Array>(batch, "value_f64")?;
    let valid = column::<BooleanArray>(batch, "is_valid")?;
    let maximum = usize::try_from(policy.maximum_orders).map_err(|_| HftError::RowOverflow)?;
    let mut orders = Vec::new();
    for row in 0..batch.num_rows() {
        if orders.len() >= maximum
            || !valid.value(row)
            || values.is_null(row)
            || !values.value(row).is_finite()
            || values.value(row).abs() < policy.absolute_signal_threshold
            || values.value(row) == 0.0
        {
            continue;
        }
        orders.push(OrderRequest {
            client_order_id: format!("factor-signal-{row:08}"),
            instrument_id: instruments.value(row),
            decision_time: TimestampNs::from_unix_nanos(available.value(row)),
            side: if values.value(row).is_sign_positive() {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            },
            order_type: OrderType::Market,
            quantity_units: policy.quantity_units,
            time_in_force: policy.time_in_force,
        });
    }
    Ok(orders)
}

fn trusted_source_evidence(
    store: &SqliteExperimentStore,
    target: &Experiment,
    evidence_id: ObjectId,
    required_role: &str,
    required_metrics: &[&str],
) -> Result<fh_experiment::EvidenceRecord, HftError> {
    validate_predecessor(
        store,
        target.descriptor.run_id,
        target.descriptor.candidate_id,
        evidence_id,
        required_role,
        required_metrics,
    )
}

pub(crate) fn validate_predecessor(
    store: &SqliteExperimentStore,
    run_id: ObjectId,
    candidate_id: ObjectId,
    evidence_id: ObjectId,
    required_role: &str,
    required_metrics: &[&str],
) -> Result<fh_experiment::EvidenceRecord, HftError> {
    let evidence = store.get_evidence(evidence_id)?;
    let experiment = store.get_experiment(evidence.experiment_id)?;
    if !evidence.healthy
        || evidence.run_id != run_id
        || evidence.candidate_id != candidate_id
        || evidence.bundle.view != EvaluationView::Exploration
        || experiment.state != ExperimentState::Succeeded
        || !fh_policy::promotion_verdict(&evidence.bundle).passed
        || required_metrics.iter().any(|required| {
            !evidence
                .bundle
                .metrics
                .iter()
                .any(|metric| metric.metric_id == *required && metric.valid)
        })
    {
        return Err(HftError::InvalidSourceEvidence(evidence_id));
    }
    let manifest = store.verified_artifact_manifest(experiment.id)?;
    if !manifest
        .outputs
        .iter()
        .any(|output| output.role == required_role)
    {
        return Err(HftError::InvalidSourceEvidence(evidence_id));
    }
    Ok(evidence)
}

fn metric(id: &str, value: Option<f64>, sample_count: u64) -> MetricResult {
    MetricResult {
        metric_id: id.to_owned(),
        value,
        sample_count,
        stderr: None,
        valid: value.is_some_and(f64::is_finite),
    }
}

fn gate(id: &str, passed: bool) -> GateResult {
    GateResult {
        metric: id.to_owned(),
        passed,
    }
}

fn pearson(pairs: &[(f64, f64)]) -> Option<f64> {
    if pairs.len() < 3 {
        return None;
    }
    let count = u32::try_from(pairs.len()).ok().map(f64::from)?;
    let left_mean = pairs.iter().map(|(left, _)| *left).sum::<f64>() / count;
    let right_mean = pairs.iter().map(|(_, right)| *right).sum::<f64>() / count;
    let covariance = pairs
        .iter()
        .map(|(left, right)| (*left - left_mean) * (*right - right_mean))
        .sum::<f64>();
    let left_variance = pairs
        .iter()
        .map(|(left, _)| (*left - left_mean).powi(2))
        .sum::<f64>();
    let right_variance = pairs
        .iter()
        .map(|(_, right)| (*right - right_mean).powi(2))
        .sum::<f64>();
    (left_variance > 0.0 && right_variance > 0.0)
        .then(|| covariance / (left_variance * right_variance).sqrt())
        .filter(|value| value.is_finite())
}

fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &'static str) -> Result<&'a T, HftError> {
    batch
        .column_by_name(name)
        .and_then(|array| array.as_any().downcast_ref::<T>())
        .ok_or(HftError::MissingColumn(name))
}

fn ratio_u64(numerator: u64, denominator: u64) -> f64 {
    if denominator == 0 {
        0.0
    } else {
        u64_f64(numerator) / u64_f64(denominator)
    }
}

fn valid_ref(value: &str, prefix: &str) -> bool {
    value.starts_with(prefix)
        && value.contains('@')
        && !value.bytes().any(|byte| byte.is_ascii_whitespace())
}

fn unit_interval(value: f64) -> bool {
    value.is_finite() && (0.0..=1.0).contains(&value)
}

fn non_negative_finite(value: f64) -> bool {
    value.is_finite() && value >= 0.0
}

fn quote_condition(value: QuoteCondition) -> &'static str {
    match value {
        QuoteCondition::Normal => "normal",
        QuoteCondition::Halted => "halted",
        QuoteCondition::Indicative => "indicative",
        QuoteCondition::Auction => "auction",
    }
}

fn aggressor_side(value: AggressorSide) -> &'static str {
    match value {
        AggressorSide::Unknown => "unknown",
        AggressorSide::Buy => "buy",
        AggressorSide::Sell => "sell",
    }
}

fn trade_type(value: TradeType) -> &'static str {
    match value {
        TradeType::Regular => "regular",
        TradeType::Auction => "auction",
        TradeType::Cross => "cross",
        TradeType::Correction => "correction",
    }
}

fn usize_u64(value: usize) -> Result<u64, HftError> {
    u64::try_from(value).map_err(|_| HftError::RowOverflow)
}

#[allow(clippy::cast_precision_loss)]
fn u64_f64(value: u64) -> f64 {
    value as f64
}

#[allow(clippy::cast_precision_loss)]
fn i128_f64(value: i128) -> f64 {
    value as f64
}

/// Governed HFT replay/simulation failure.
#[derive(Debug, Error)]
pub enum HftError {
    #[error("invalid HFT replay plan")]
    InvalidReplayPlan,
    #[error("invalid HFT simulation plan")]
    InvalidSimulationPlan,
    #[error("invalid HFT signal-to-order policy")]
    InvalidSignalOrderPolicy,
    #[error("SimulationPolicy does not bind the referenced Replay configuration")]
    ReplaySimulationBinding,
    #[error("HFT candidate must use exactly one trades or quotes input")]
    UnsupportedReplayInput,
    #[error("canonical replay event {0} did not produce an emission")]
    MissingReplayEmission(ContentHash),
    #[error("HFT source Evidence {0} is not a healthy passing predecessor")]
    InvalidSourceEvidence(ObjectId),
    #[error("HFT artifact identity is missing")]
    MissingArtifactIdentity,
    #[error("HFT executor did not commit Evidence identities")]
    MissingCommittedEvidence,
    #[error("HFT artifact is missing column '{0}'")]
    MissingColumn(&'static str),
    #[error("HFT row count overflow")]
    RowOverflow,
    #[error("HFT replay failed: {0}")]
    Replay(#[from] fh_replay::ReplayError),
    #[error("HFT label computation failed: {0}")]
    Label(#[from] fh_labels::LabelError),
    #[error("HFT batch execution failed: {0}")]
    Batch(#[from] fh_batch::BatchError),
    #[error("HFT Arrow construction failed: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error("HFT simulation failed: {0}")]
    Simulation(#[from] fh_sim::SimulationError),
    #[error("HFT Evidence construction failed: {0}")]
    Evaluation(#[from] fh_eval::EvalError),
    #[error("HFT experiment transition failed: {0}")]
    Experiment(#[from] fh_experiment::ExperimentError),
    #[error("HFT candidate plan lookup failed: {0}")]
    Memory(#[from] MemoryError),
    #[error("HFT canonical hashing failed: {0}")]
    Canonical(#[from] CanonicalJsonError),
}
