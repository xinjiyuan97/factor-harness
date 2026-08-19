use std::collections::{BTreeMap, BTreeSet};

use arrow_array::{Array, BooleanArray, Float64Array, TimestampNanosecondArray, UInt64Array};
use fh_batch::{ArtifactInputs, ArtifactPayload, ArtifactType};
use fh_eval::{EvaluationView, GateResult, MetricResult};
use fh_experiment::{
    AccessGrant, BeginAttempt, BudgetAmounts, Capability as ExperimentCapability, CommitResult,
    CreateCandidate, CreateExperiment, ExperimentDescriptor, ExperimentError, ExperimentState,
    MiningStudyState, MiningTrialState, ModelComponentLineage, RegisterModelCandidate,
    SqliteExperimentStore,
};
use fh_mining::{
    CombinationMethod, FactorSeries, FeatureRow, ModelDataset, ModelFitRequest, ModelFitter,
    NoveltyAnalyzer, NoveltyReport, PreprocessPlan, ResidualizedSeries, TrainingView,
};
use fh_types::{ContentHash, ObjectId, TimestampNs, canonical_json_bytes, hash_canonical_json};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Policy-owned recipe for trusted novelty, clustering, and residual-information analysis.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NoveltyPlan {
    pub resource_ref: String,
    pub threshold: f64,
    pub minimum_novelty: f64,
    pub residual_ridge_lambda: f64,
    pub evaluation_plan_hash: ContentHash,
    pub engine_build_id: String,
    pub reserve: BudgetAmounts,
}

impl NoveltyPlan {
    pub(crate) fn validate(&self) -> Result<(), MiningAnalysisError> {
        if self.resource_ref.is_empty()
            || self.engine_build_id.is_empty()
            || !self.threshold.is_finite()
            || !(0.0..=1.0).contains(&self.threshold)
            || !self.minimum_novelty.is_finite()
            || !(0.0..=1.0).contains(&self.minimum_novelty)
            || !self.residual_ridge_lambda.is_finite()
            || self.residual_ridge_lambda < 0.0
        {
            return Err(MiningAnalysisError::InvalidPlan);
        }
        Ok(())
    }
}

/// Policy-owned model recipe; the Agent selects only this immutable reference.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelPlan {
    pub resource_ref: String,
    pub method: CombinationMethod,
    pub preprocessing: PreprocessPlan,
    pub cost_bps: f64,
    pub maximum_turnover: f64,
    pub maximum_cost: f64,
    pub minimum_training_correlation: f64,
    pub evaluation_plan_hash: ContentHash,
    pub engine_build_id: String,
    pub reserve: BudgetAmounts,
}

impl ModelPlan {
    pub(crate) fn validate(&self) -> Result<(), MiningAnalysisError> {
        if self.resource_ref.is_empty()
            || self.engine_build_id.is_empty()
            || !self.cost_bps.is_finite()
            || self.cost_bps < 0.0
            || !self.maximum_turnover.is_finite()
            || self.maximum_turnover < 0.0
            || !self.maximum_cost.is_finite()
            || self.maximum_cost < 0.0
            || !self.minimum_training_correlation.is_finite()
            || !(-1.0..=1.0).contains(&self.minimum_training_correlation)
        {
            return Err(MiningAnalysisError::InvalidModelPlan);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct SourceArtifactFact {
    trial_id: ContentHash,
    factor_id: ContentHash,
    candidate_id: ObjectId,
    experiment_id: ObjectId,
    evidence_id: ObjectId,
    manifest_hash: ContentHash,
    factor_values_hash: ContentHash,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    labels_hash: Option<ContentHash>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct NoveltyArtifact {
    schema_version: String,
    study_id: ObjectId,
    novelty_plan_ref: String,
    subject_factor_id: ContentHash,
    source_artifacts: Vec<SourceArtifactFact>,
    report: NoveltyReport,
    residuals: BTreeMap<ContentHash, ResidualizedSeries>,
}

/// One candidate's committed supplemental Evidence.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct NoveltyEvidenceResult {
    candidate_id: ObjectId,
    factor_id: ContentHash,
    experiment_id: ObjectId,
    evidence_id: ObjectId,
    artifact_manifest_hash: ContentHash,
    novelty: f64,
    maximum_absolute_correlation: f64,
}

/// Result returned to the Agent without exposing raw factor rows.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct NoveltyStudyResult {
    study_id: ObjectId,
    analyzed_rung: u32,
    row_count: u64,
    threshold: f64,
    clusters: Vec<Vec<ContentHash>>,
    evidence: Vec<NoveltyEvidenceResult>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct CombinationEvaluation {
    schema_version: String,
    model_plan_ref: String,
    study_id: ObjectId,
    components: Vec<SourceArtifactFact>,
    training_correlation: f64,
    turnover: f64,
    estimated_cost: f64,
    cost_bps: f64,
    row_count: u64,
}

/// Governed combination Candidate and its committed model/cost Evidence identities.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct ModelStudyResult {
    study_id: ObjectId,
    candidate_id: ObjectId,
    model_hash: ContentHash,
    component_factor_ids: Vec<ContentHash>,
    experiment_id: ObjectId,
    evidence_id: ObjectId,
    artifact_manifest_hash: ContentHash,
    training_correlation: f64,
    turnover: f64,
    estimated_cost: f64,
}

#[derive(Debug)]
struct LoadedFactor {
    source: SourceArtifactFact,
    experiment: fh_experiment::Experiment,
    keys: Vec<(u64, i64)>,
    series: FactorSeries,
}

type AlignedValues = (Vec<(u64, i64)>, Vec<Option<f64>>);

/// Resolves final-rung succeeded artifacts, performs Rust novelty analysis, and publishes one
/// immutable supplemental Experiment/Evidence object per candidate.
#[allow(clippy::too_many_lines)]
pub(crate) fn analyze_study(
    store: &SqliteExperimentStore,
    run_id: ObjectId,
    study_id: ObjectId,
    plan: &NoveltyPlan,
    idempotency_key: &str,
) -> Result<NoveltyStudyResult, MiningAnalysisError> {
    plan.validate()?;
    let (analyzed_rung, loaded) = load_final_factors(store, run_id, study_id)?;
    let series = loaded
        .iter()
        .map(|factor| factor.series.clone())
        .collect::<Vec<_>>();
    let report = NoveltyAnalyzer.analyze(&series, plan.threshold)?;
    let residuals = residualize_clusters(&series, &report, plan.residual_ridge_lambda)?;
    let source_artifacts = loaded
        .iter()
        .map(|factor| factor.source.clone())
        .collect::<Vec<_>>();
    let snapshot_hash = common_snapshot_hash(store, &loaded)?;
    let mut committed = Vec::with_capacity(loaded.len());
    for factor in &loaded {
        let novelty_score = report
            .scores
            .iter()
            .find(|score| score.factor_id == factor.source.factor_id)
            .ok_or(MiningAnalysisError::MissingNoveltyScore)?;
        let experiment = store.create_experiment(
            &AccessGrant::unrestricted(
                "novelty-policy",
                BTreeSet::from([ExperimentCapability::ExperimentScreen]),
            ),
            &CreateExperiment {
                descriptor: ExperimentDescriptor {
                    run_id,
                    candidate_id: factor.source.candidate_id,
                    snapshot_id: factor.experiment.descriptor.snapshot_id,
                    split_plan_hash: factor.experiment.descriptor.split_plan_hash,
                    evaluation_plan_hash: plan.evaluation_plan_hash,
                    simulation_policy_hash: factor.experiment.descriptor.simulation_policy_hash,
                    engine_build_id: plan.engine_build_id.clone(),
                    plan_hash: factor.experiment.descriptor.plan_hash,
                    view: EvaluationView::Exploration,
                },
                reserve: plan.reserve,
                trace_id: format!("mining-novelty:{study_id}"),
                idempotency_key: format!(
                    "{idempotency_key}:novelty:{}",
                    factor.source.candidate_id
                ),
            },
        )?;
        let succeeded = if experiment.state == ExperimentState::Succeeded {
            experiment
        } else {
            let attempt = store.begin_attempt(&BeginAttempt {
                experiment_id: experiment.id,
                actor: "novelty-executor".to_owned(),
                idempotency_key: format!("novelty-attempt:{}", experiment.id),
            })?;
            let artifact = NoveltyArtifact {
                schema_version: "1.0".to_owned(),
                study_id,
                novelty_plan_ref: plan.resource_ref.clone(),
                subject_factor_id: factor.source.factor_id,
                source_artifacts: source_artifacts.clone(),
                report: report.clone(),
                residuals: residuals.clone(),
            };
            let bytes = canonical_json_bytes(&artifact)?;
            let published = store.publish_artifact(
                experiment.id,
                attempt.id,
                ArtifactInputs {
                    snapshot_manifest_hash: snapshot_hash,
                    plan_hash: experiment.descriptor.plan_hash,
                    split_plan_hash: experiment.descriptor.split_plan_hash,
                    evaluation_plan_hash: experiment.descriptor.evaluation_plan_hash,
                    simulation_policy_hash: experiment.descriptor.simulation_policy_hash,
                    engine_build_id: experiment.descriptor.engine_build_id.clone(),
                },
                ArtifactType::Evaluation,
                &[ArtifactPayload::Json {
                    role: "novelty_analysis",
                    file_name: "novelty-analysis.json",
                    bytes: &bytes,
                }],
            )?;
            let valid_samples = u64::try_from(
                factor
                    .series
                    .values
                    .iter()
                    .filter(|value| value.is_some())
                    .count(),
            )
            .map_err(|_| MiningAnalysisError::RowOverflow)?;
            let coverage = if report.row_count == 0 {
                0.0
            } else {
                f64::from(
                    u32::try_from(valid_samples).map_err(|_| MiningAnalysisError::RowOverflow)?,
                ) / f64::from(
                    u32::try_from(report.row_count)
                        .map_err(|_| MiningAnalysisError::RowOverflow)?,
                )
            };
            let mut metrics = vec![
                MetricResult {
                    metric_id: "novelty@1".to_owned(),
                    value: Some(novelty_score.novelty),
                    sample_count: valid_samples,
                    stderr: None,
                    valid: true,
                },
                MetricResult {
                    metric_id: "max_factor_correlation@1".to_owned(),
                    value: Some(novelty_score.maximum_absolute_correlation),
                    sample_count: valid_samples,
                    stderr: None,
                    valid: true,
                },
            ];
            if let Some(residual) = residuals.get(&factor.source.factor_id) {
                metrics.push(MetricResult {
                    metric_id: "residual_information@1".to_owned(),
                    value: Some(1.0 - residual.in_sample_r_squared),
                    sample_count: residual.complete_rows,
                    stderr: None,
                    valid: true,
                });
            }
            let evidence = fh_eval::EvidenceBundle::from_executor_facts(
                EvaluationView::Exploration,
                report.row_count,
                valid_samples,
                coverage,
                metrics,
                vec![GateResult {
                    metric: "novelty@1".to_owned(),
                    passed: novelty_score.novelty >= plan.minimum_novelty,
                }],
                Vec::new(),
            )?;
            store.commit_result(&CommitResult {
                experiment_id: experiment.id,
                attempt_id: attempt.id,
                artifact_manifest: published.manifest,
                evidence,
                actor: "novelty-executor".to_owned(),
            })?
        };
        let evidence_id = succeeded
            .evidence_id
            .ok_or(MiningAnalysisError::MissingCommittedEvidence)?;
        committed.push(NoveltyEvidenceResult {
            candidate_id: factor.source.candidate_id,
            factor_id: factor.source.factor_id,
            experiment_id: succeeded.id,
            evidence_id,
            artifact_manifest_hash: succeeded
                .artifact_manifest_hash
                .ok_or(MiningAnalysisError::MissingCommittedEvidence)?,
            novelty: novelty_score.novelty,
            maximum_absolute_correlation: novelty_score.maximum_absolute_correlation,
        });
    }
    Ok(NoveltyStudyResult {
        study_id,
        analyzed_rung,
        row_count: report.row_count,
        threshold: report.threshold,
        clusters: report.clusters,
        evidence: committed,
    })
}

/// Fits a policy-owned combination on trusted final-rung factor/label artifacts, registers a
/// durable model Candidate, and atomically publishes its model plus turnover/cost Evidence.
#[allow(clippy::too_many_lines)]
pub(crate) fn fit_study_model(
    store: &SqliteExperimentStore,
    run_id: ObjectId,
    study_id: ObjectId,
    plan: &ModelPlan,
    idempotency_key: &str,
) -> Result<ModelStudyResult, MiningAnalysisError> {
    plan.validate()?;
    let (_, loaded) = load_final_factors(store, run_id, study_id)?;
    let first = loaded.first().ok_or(MiningAnalysisError::EmptyFinalRung)?;
    let label_hashes = loaded
        .iter()
        .map(|factor| factor.source.labels_hash)
        .collect::<BTreeSet<_>>();
    let label_hash = match label_hashes.into_iter().collect::<Vec<_>>().as_slice() {
        [Some(hash)] => *hash,
        _ => return Err(MiningAnalysisError::MixedLabelArtifacts),
    };
    let label_batch = store.read_verified_parquet(first.source.experiment_id, "labels")?;
    let labels = label_values(&label_batch)?;
    let source_artifacts = loaded
        .iter()
        .map(|factor| factor.source.clone())
        .collect::<Vec<_>>();
    let source_artifact_hash = hash_canonical_json(&serde_json::json!({
        "components": source_artifacts,
        "labels_hash": label_hash,
    }))?;
    let rows = first
        .keys
        .iter()
        .enumerate()
        .map(|(index, key)| FeatureRow {
            observation_time: TimestampNs::from_unix_nanos(key.1),
            features: loaded
                .iter()
                .map(|factor| (factor.source.factor_id, factor.series.values[index]))
                .collect(),
            label: labels.get(key).copied().flatten(),
        })
        .collect::<Vec<_>>();
    let model = ModelFitter.fit(&ModelFitRequest {
        schema_version: "1.0".to_owned(),
        method: plan.method.clone(),
        preprocessing: plan.preprocessing.clone(),
        dataset: ModelDataset {
            source_artifact_hash,
            split_plan_hash: first.experiment.descriptor.split_plan_hash,
            view: TrainingView::Exploration,
            rows: rows.clone(),
        },
    })?;
    model.verify_hash()?;
    let predictions = ModelFitter.predict(&model, &rows)?;
    let (training_correlation, turnover, training_count) =
        combination_metrics(&first.keys, &rows, &predictions)?;
    let estimated_cost = turnover * plan.cost_bps / 10_000.0;
    let family_fingerprint = hash_canonical_json(&serde_json::json!({
        "kind": "combination_model",
        "components": model.components,
        "method": model.method,
    }))?;
    let candidate = store.create_candidate(&CreateCandidate {
        run_id,
        factor_spec_hash: model.model_hash,
        family_fingerprint,
        plan_hash: model.model_hash,
        actor: "model-fitter".to_owned(),
        trace_id: format!("mining-model:{study_id}"),
        idempotency_key: format!("{idempotency_key}:candidate"),
    })?;
    let components = loaded
        .iter()
        .map(|factor| {
            Ok(ModelComponentLineage {
                factor_id: factor.source.factor_id,
                candidate_id: factor.source.candidate_id,
                source_experiment_id: factor.source.experiment_id,
                source_evidence_id: factor.source.evidence_id,
                novelty_evidence_id: passing_novelty_evidence(
                    store,
                    run_id,
                    factor.source.candidate_id,
                )?,
                source_manifest_hash: factor.source.manifest_hash,
                factor_values_hash: factor.source.factor_values_hash,
            })
        })
        .collect::<Result<Vec<_>, MiningAnalysisError>>()?;
    store.register_model_candidate(&RegisterModelCandidate {
        candidate_id: candidate.id,
        study_id,
        model: model.clone(),
        components,
        actor: "model-fitter".to_owned(),
        trace_id: format!("mining-model:{study_id}"),
        idempotency_key: format!("{idempotency_key}:register"),
    })?;
    let experiment = store.create_experiment(
        &AccessGrant::unrestricted(
            "model-policy",
            BTreeSet::from([ExperimentCapability::ExperimentScreen]),
        ),
        &CreateExperiment {
            descriptor: ExperimentDescriptor {
                run_id,
                candidate_id: candidate.id,
                snapshot_id: first.experiment.descriptor.snapshot_id,
                split_plan_hash: first.experiment.descriptor.split_plan_hash,
                evaluation_plan_hash: plan.evaluation_plan_hash,
                simulation_policy_hash: first.experiment.descriptor.simulation_policy_hash,
                engine_build_id: plan.engine_build_id.clone(),
                plan_hash: model.model_hash,
                view: EvaluationView::Exploration,
            },
            reserve: plan.reserve,
            trace_id: format!("mining-model-evaluation:{study_id}"),
            idempotency_key: format!("{idempotency_key}:experiment"),
        },
    )?;
    let succeeded = if experiment.state == ExperimentState::Succeeded {
        experiment
    } else {
        let attempt = store.begin_attempt(&BeginAttempt {
            experiment_id: experiment.id,
            actor: "model-executor".to_owned(),
            idempotency_key: format!("model-attempt:{}", experiment.id),
        })?;
        let evaluation = CombinationEvaluation {
            schema_version: "1.0".to_owned(),
            model_plan_ref: plan.resource_ref.clone(),
            study_id,
            components: source_artifacts,
            training_correlation,
            turnover,
            estimated_cost,
            cost_bps: plan.cost_bps,
            row_count: u64::try_from(rows.len()).map_err(|_| MiningAnalysisError::RowOverflow)?,
        };
        let model_bytes = canonical_json_bytes(&model)?;
        let evaluation_bytes = canonical_json_bytes(&evaluation)?;
        let published = store.publish_artifact(
            experiment.id,
            attempt.id,
            ArtifactInputs {
                snapshot_manifest_hash: common_snapshot_hash(store, &loaded)?,
                plan_hash: experiment.descriptor.plan_hash,
                split_plan_hash: experiment.descriptor.split_plan_hash,
                evaluation_plan_hash: experiment.descriptor.evaluation_plan_hash,
                simulation_policy_hash: experiment.descriptor.simulation_policy_hash,
                engine_build_id: experiment.descriptor.engine_build_id.clone(),
            },
            ArtifactType::ExperimentResult,
            &[
                ArtifactPayload::Json {
                    role: "model_artifact",
                    file_name: "model-artifact.json",
                    bytes: &model_bytes,
                },
                ArtifactPayload::Json {
                    role: "combination_evaluation",
                    file_name: "combination-evaluation.json",
                    bytes: &evaluation_bytes,
                },
            ],
        )?;
        let attempted = u64::try_from(rows.len()).map_err(|_| MiningAnalysisError::RowOverflow)?;
        let coverage = ratio(training_count, attempted)?;
        let metrics = vec![
            MetricResult {
                metric_id: "training_correlation@1".to_owned(),
                value: Some(training_correlation),
                sample_count: training_count,
                stderr: None,
                valid: true,
            },
            MetricResult {
                metric_id: "combination_turnover@1".to_owned(),
                value: Some(turnover),
                sample_count: attempted,
                stderr: None,
                valid: true,
            },
            MetricResult {
                metric_id: "combination_cost@1".to_owned(),
                value: Some(estimated_cost),
                sample_count: attempted,
                stderr: None,
                valid: true,
            },
        ];
        let evidence = fh_eval::EvidenceBundle::from_executor_facts(
            EvaluationView::Exploration,
            attempted,
            training_count,
            coverage,
            metrics,
            vec![
                GateResult {
                    metric: "training_correlation@1".to_owned(),
                    passed: training_correlation >= plan.minimum_training_correlation,
                },
                GateResult {
                    metric: "combination_turnover@1".to_owned(),
                    passed: turnover <= plan.maximum_turnover,
                },
                GateResult {
                    metric: "combination_cost@1".to_owned(),
                    passed: estimated_cost <= plan.maximum_cost,
                },
            ],
            Vec::new(),
        )?;
        store.commit_result(&CommitResult {
            experiment_id: experiment.id,
            attempt_id: attempt.id,
            artifact_manifest: published.manifest,
            evidence,
            actor: "model-executor".to_owned(),
        })?
    };
    Ok(ModelStudyResult {
        study_id,
        candidate_id: candidate.id,
        model_hash: model.model_hash,
        component_factor_ids: model.components,
        experiment_id: succeeded.id,
        evidence_id: succeeded
            .evidence_id
            .ok_or(MiningAnalysisError::MissingCommittedEvidence)?,
        artifact_manifest_hash: succeeded
            .artifact_manifest_hash
            .ok_or(MiningAnalysisError::MissingCommittedEvidence)?,
        training_correlation,
        turnover,
        estimated_cost,
    })
}

fn load_final_factors(
    store: &SqliteExperimentStore,
    run_id: ObjectId,
    study_id: ObjectId,
) -> Result<(u32, Vec<LoadedFactor>), MiningAnalysisError> {
    let study = store.get_mining_study(study_id)?;
    if study.run_id != run_id {
        return Err(MiningAnalysisError::RunMismatch);
    }
    if study.state != MiningStudyState::Completed {
        return Err(MiningAnalysisError::StudyNotCompleted(study_id));
    }
    let trials = store.mining_trials(study_id)?;
    let analyzed_rung = trials
        .iter()
        .filter(|trial| trial.state == MiningTrialState::Succeeded)
        .map(|trial| trial.trial.rung)
        .max()
        .ok_or(MiningAnalysisError::EmptyFinalRung)?;
    let selected = trials.iter().filter(|trial| {
        trial.state == MiningTrialState::Succeeded && trial.trial.rung == analyzed_rung
    });
    let mut loaded = Vec::new();
    for trial in selected {
        let candidate_id = trial
            .candidate_id
            .ok_or(MiningAnalysisError::IncompleteTrialLineage)?;
        let experiment_id = trial
            .experiment_id
            .ok_or(MiningAnalysisError::IncompleteTrialLineage)?;
        let evidence_id = trial
            .evidence_id
            .ok_or(MiningAnalysisError::IncompleteTrialLineage)?;
        let candidate = store.get_candidate(candidate_id)?;
        let experiment = store.get_experiment(experiment_id)?;
        let evidence = store.get_evidence(evidence_id)?;
        if candidate.run_id != run_id
            || experiment.descriptor.run_id != run_id
            || experiment.descriptor.candidate_id != candidate_id
            || experiment.state != ExperimentState::Succeeded
            || experiment.evidence_id != Some(evidence_id)
            || !evidence.healthy
            || evidence.bundle.view != EvaluationView::Exploration
        {
            return Err(MiningAnalysisError::IncompleteTrialLineage);
        }
        evidence.bundle.verify_hash()?;
        let manifest = store.verified_artifact_manifest(experiment_id)?;
        let manifest_hash = manifest
            .manifest_hash
            .ok_or(MiningAnalysisError::IncompleteTrialLineage)?;
        let output = manifest
            .outputs
            .iter()
            .find(|output| output.role == "factor_values")
            .ok_or(MiningAnalysisError::MissingFactorValues)?;
        let labels_hash = manifest
            .outputs
            .iter()
            .find(|output| output.role == "labels")
            .map(|output| output.content_hash);
        let batch = store.read_verified_parquet(experiment_id, "factor_values")?;
        let (keys, values) = factor_values(&batch)?;
        loaded.push(LoadedFactor {
            source: SourceArtifactFact {
                trial_id: trial.trial.trial_id,
                factor_id: candidate.factor_spec_hash,
                candidate_id,
                experiment_id,
                evidence_id,
                manifest_hash,
                factor_values_hash: output.content_hash,
                labels_hash,
            },
            experiment,
            keys,
            series: FactorSeries {
                factor_id: candidate.factor_spec_hash,
                values,
            },
        });
    }
    loaded.sort_by_key(|factor| factor.source.factor_id);
    let expected_keys = loaded
        .first()
        .ok_or(MiningAnalysisError::EmptyFinalRung)?
        .keys
        .clone();
    if loaded.iter().any(|factor| factor.keys != expected_keys) {
        return Err(MiningAnalysisError::MisalignedArtifacts);
    }
    Ok((analyzed_rung, loaded))
}

fn label_values(
    batch: &arrow_array::RecordBatch,
) -> Result<BTreeMap<(u64, i64), Option<f64>>, MiningAnalysisError> {
    let instruments = column::<UInt64Array>(batch, "instrument_id")?;
    let times = column::<TimestampNanosecondArray>(batch, "observation_time")?;
    let values = column::<Float64Array>(batch, "value_f64")?;
    let valid = column::<BooleanArray>(batch, "is_valid")?;
    let mut labels = BTreeMap::new();
    for row in 0..batch.num_rows() {
        if instruments.is_null(row) || times.is_null(row) || valid.is_null(row) {
            return Err(MiningAnalysisError::InvalidLabelRows);
        }
        let value = if valid.value(row) && !values.is_null(row) && values.value(row).is_finite() {
            Some(values.value(row))
        } else {
            None
        };
        if labels
            .insert((instruments.value(row), times.value(row)), value)
            .is_some()
        {
            return Err(MiningAnalysisError::DuplicateLabelRow);
        }
    }
    Ok(labels)
}

fn passing_novelty_evidence(
    store: &SqliteExperimentStore,
    run_id: ObjectId,
    candidate_id: ObjectId,
) -> Result<ObjectId, MiningAnalysisError> {
    store
        .evidence_for_run(run_id)?
        .into_iter()
        .rev()
        .find(|evidence| {
            evidence.candidate_id == candidate_id
                && evidence.healthy
                && evidence
                    .bundle
                    .metrics
                    .iter()
                    .any(|metric| metric.metric_id == "novelty@1" && metric.valid)
                && evidence
                    .bundle
                    .hard_gates
                    .iter()
                    .any(|gate| gate.metric == "novelty@1" && gate.passed)
        })
        .map(|evidence| evidence.id)
        .ok_or(MiningAnalysisError::NoveltyEvidenceRequired(candidate_id))
}

fn combination_metrics(
    keys: &[(u64, i64)],
    rows: &[FeatureRow],
    predictions: &[fh_mining::ModelPrediction],
) -> Result<(f64, f64, u64), MiningAnalysisError> {
    if keys.len() != rows.len() || rows.len() != predictions.len() {
        return Err(MiningAnalysisError::PredictionAlignment);
    }
    let pairs = rows
        .iter()
        .zip(predictions)
        .filter_map(|(row, prediction)| row.label.map(|label| (prediction.value, label)))
        .collect::<Vec<_>>();
    let correlation = pearson(&pairs);
    let mut previous = BTreeMap::<u64, f64>::new();
    let mut turnover_sum = 0.0;
    let mut transitions = 0_u64;
    for (key, prediction) in keys.iter().zip(predictions) {
        if let Some(prior) = previous.insert(key.0, prediction.value) {
            turnover_sum += (prediction.value - prior).abs();
            transitions = transitions
                .checked_add(1)
                .ok_or(MiningAnalysisError::RowOverflow)?;
        }
    }
    let turnover = if transitions == 0 {
        0.0
    } else {
        turnover_sum
            / f64::from(u32::try_from(transitions).map_err(|_| MiningAnalysisError::RowOverflow)?)
    };
    Ok((
        correlation,
        turnover,
        u64::try_from(pairs.len()).map_err(|_| MiningAnalysisError::RowOverflow)?,
    ))
}

fn pearson(pairs: &[(f64, f64)]) -> f64 {
    let count = u32::try_from(pairs.len()).unwrap_or(u32::MAX);
    if count < 2 {
        return 0.0;
    }
    let mean_left = pairs.iter().map(|pair| pair.0).sum::<f64>() / f64::from(count);
    let mean_right = pairs.iter().map(|pair| pair.1).sum::<f64>() / f64::from(count);
    let mut covariance = 0.0;
    let mut left_variance = 0.0;
    let mut right_variance = 0.0;
    for (left, right) in pairs {
        let left_delta = left - mean_left;
        let right_delta = right - mean_right;
        covariance += left_delta * right_delta;
        left_variance += left_delta * left_delta;
        right_variance += right_delta * right_delta;
    }
    let denominator = (left_variance * right_variance).sqrt();
    if denominator > 0.0 {
        (covariance / denominator).clamp(-1.0, 1.0)
    } else {
        0.0
    }
}

fn ratio(numerator: u64, denominator: u64) -> Result<f64, MiningAnalysisError> {
    if denominator == 0 {
        return Ok(0.0);
    }
    Ok(
        f64::from(u32::try_from(numerator).map_err(|_| MiningAnalysisError::RowOverflow)?)
            / f64::from(u32::try_from(denominator).map_err(|_| MiningAnalysisError::RowOverflow)?),
    )
}

fn factor_values(batch: &arrow_array::RecordBatch) -> Result<AlignedValues, MiningAnalysisError> {
    let instruments = column::<UInt64Array>(batch, "instrument_id")?;
    let times = column::<TimestampNanosecondArray>(batch, "event_time")?;
    let values = column::<Float64Array>(batch, "value_f64")?;
    let valid = column::<BooleanArray>(batch, "is_valid")?;
    let mut rows = BTreeMap::new();
    for row in 0..batch.num_rows() {
        if instruments.is_null(row) || times.is_null(row) || valid.is_null(row) {
            return Err(MiningAnalysisError::InvalidFactorRows);
        }
        let value = if valid.value(row) && !values.is_null(row) && values.value(row).is_finite() {
            Some(values.value(row))
        } else {
            None
        };
        if rows
            .insert((instruments.value(row), times.value(row)), value)
            .is_some()
        {
            return Err(MiningAnalysisError::DuplicateFactorRow);
        }
    }
    Ok(rows.into_iter().unzip())
}

fn column<'a, T: 'static>(
    batch: &'a arrow_array::RecordBatch,
    name: &'static str,
) -> Result<&'a T, MiningAnalysisError> {
    batch
        .column_by_name(name)
        .and_then(|array| array.as_any().downcast_ref::<T>())
        .ok_or(MiningAnalysisError::MissingColumn(name))
}

fn residualize_clusters(
    series: &[FactorSeries],
    report: &NoveltyReport,
    ridge_lambda: f64,
) -> Result<BTreeMap<ContentHash, ResidualizedSeries>, MiningAnalysisError> {
    let mut residuals = BTreeMap::new();
    for cluster in &report.clusters {
        if cluster.len() < 2 {
            continue;
        }
        for target in cluster {
            let controls = cluster
                .iter()
                .copied()
                .filter(|control| control != target)
                .collect::<Vec<_>>();
            residuals.insert(
                *target,
                NoveltyAnalyzer.residualize(series, *target, &controls, ridge_lambda)?,
            );
        }
    }
    Ok(residuals)
}

fn common_snapshot_hash(
    store: &SqliteExperimentStore,
    loaded: &[LoadedFactor],
) -> Result<ContentHash, MiningAnalysisError> {
    let hashes = loaded
        .iter()
        .map(|factor| {
            Ok(store
                .verified_artifact_manifest(factor.source.experiment_id)?
                .inputs
                .snapshot_manifest_hash)
        })
        .collect::<Result<BTreeSet<_>, ExperimentError>>()?;
    if hashes.len() != 1 {
        return Err(MiningAnalysisError::MixedSnapshotArtifacts);
    }
    hashes
        .into_iter()
        .next()
        .ok_or(MiningAnalysisError::EmptyFinalRung)
}

/// Trusted novelty analysis failure.
#[derive(Debug, Error)]
pub enum MiningAnalysisError {
    #[error("invalid policy-owned novelty plan")]
    InvalidPlan,
    #[error("invalid policy-owned combination model plan")]
    InvalidModelPlan,
    #[error("study does not belong to the requested run")]
    RunMismatch,
    #[error("mining study {0} must be completed before novelty analysis")]
    StudyNotCompleted(ObjectId),
    #[error("completed mining study has no succeeded final-rung trials")]
    EmptyFinalRung,
    #[error("mining trial is missing healthy candidate/experiment/evidence lineage")]
    IncompleteTrialLineage,
    #[error("factor artifact is missing factor_values output")]
    MissingFactorValues,
    #[error("verified factor artifacts do not have identical observation keys")]
    MisalignedArtifacts,
    #[error("factor artifact is missing required column '{0}'")]
    MissingColumn(&'static str),
    #[error("factor artifact contains null identity or validity fields")]
    InvalidFactorRows,
    #[error("factor artifact contains a duplicate instrument/time row")]
    DuplicateFactorRow,
    #[error("labels artifact contains null identity or validity fields")]
    InvalidLabelRows,
    #[error("labels artifact contains a duplicate instrument/time row")]
    DuplicateLabelRow,
    #[error("model predictions are not aligned with the authorized training panel")]
    PredictionAlignment,
    #[error("factor artifacts do not share one immutable snapshot")]
    MixedSnapshotArtifacts,
    #[error("factor artifacts do not share one verified labels artifact")]
    MixedLabelArtifacts,
    #[error("component Candidate {0} requires passing healthy novelty Evidence")]
    NoveltyEvidenceRequired(ObjectId),
    #[error("novelty report is missing a source factor score")]
    MissingNoveltyScore,
    #[error("novelty Experiment did not commit Evidence and manifest identities")]
    MissingCommittedEvidence,
    #[error("factor row count cannot be represented")]
    RowOverflow,
    #[error("experiment service failed: {0}")]
    Experiment(#[from] ExperimentError),
    #[error("mining calculation failed: {0}")]
    Mining(#[from] fh_mining::MiningError),
    #[error("Evidence calculation failed: {0}")]
    Evaluation(#[from] fh_eval::EvalError),
    #[error("canonical artifact serialization failed: {0}")]
    Canonical(#[from] fh_types::CanonicalJsonError),
}
