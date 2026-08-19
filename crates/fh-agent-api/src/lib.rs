//! Strict, path-free tool gateway for trusted automatic factor research.

mod executor;
mod hft;
mod memory;
mod mining_analysis;

use std::collections::BTreeMap;

use fh_compiler::{CompileError, ExecutionPlan, FactorCompiler};
use fh_data::{EventEntityLink, EventQuery, EventSignal, InformationEvent, InformationEventStore};
use fh_eval::EvaluationView;
use fh_experiment::{
    AdvanceMiningStudy, BudgetAmounts, CandidateState, Confidence, CreateCandidate,
    CreateExperiment, Decision, DecisionAction, Experiment, ExperimentDescriptor, ExperimentError,
    LinkMiningCandidate, LinkMiningExperiment, MiningStudyState, MiningTrialState,
    PromotionAuthorization, ResearchRunState, SqliteExperimentStore, TransitionRun,
};
use fh_mining::{
    CompletedTrial, ParameterOptimizer, SearchPlan, SearchStrategy, factor_family_fingerprint,
};
use fh_policy::{
    Capability, CapabilityToken, ParetoCandidate, PolicyEngine, PolicyError, pareto_frontier,
};
use fh_types::{
    ContentHash, ErrorCategory, ErrorCode, ErrorEnvelope, ObjectId, hash_canonical_json,
};
use memory::AppendMemory;
pub use memory::{AgentCheckpoint, FailureClass, MemoryEntry, MemoryError, ResearchMemory};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

pub use executor::{ConformanceExecutorError, DeterministicConformanceExecutor};
pub use hft::{HftError, HftReplayPlan, HftSimulationPlan, SignalOrderPolicy};
pub use mining_analysis::{MiningAnalysisError, ModelPlan, NoveltyPlan};

const API_VERSION: &str = "1.0";
const PARETO_POLICY_VERSION: &str = "promotion-pareto@1";

/// Policy-owned experiment template. Agent requests reference it by name and cannot alter it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScreenPlan {
    pub resource_ref: String,
    pub view: EvaluationView,
    pub split_plan_hash: ContentHash,
    pub evaluation_plan_hash: ContentHash,
    pub simulation_policy_hash: Option<ContentHash>,
    pub engine_build_id: String,
    pub reserve: BudgetAmounts,
}

/// Policy-owned, snapshot-bound query exposed to an Agent as aggregate event context.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InformationSummaryPlan {
    pub resource_ref: String,
    pub snapshot_set_id: ObjectId,
    pub event_store_hash: ContentHash,
    pub query: EventQuery,
}

impl InformationSummaryPlan {
    fn validate(&self, store: &InformationEventStore) -> Result<(), GatewayError> {
        if self.resource_ref.is_empty() {
            return Err(GatewayError::InvalidInformationSummaryPlan);
        }
        self.query.validate()?;
        if self.event_store_hash != store.content_hash() {
            return Err(GatewayError::InformationStoreIdentityMismatch);
        }
        Ok(())
    }
}

/// JSON-configurable event source for local Python/conformance Agent gateways.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InformationSummarySource {
    pub plan: InformationSummaryPlan,
    pub events: Vec<InformationEvent>,
    pub links: Vec<EventEntityLink>,
    pub signals: Vec<EventSignal>,
}

/// Trusted gateway configuration and application services.
#[derive(Clone, Debug)]
pub struct ToolGateway {
    store: SqliteExperimentStore,
    policy: PolicyEngine,
    compiler: FactorCompiler,
    memory: ResearchMemory,
    screen_plans: BTreeMap<String, ScreenPlan>,
    novelty_plans: BTreeMap<String, NoveltyPlan>,
    model_plans: BTreeMap<String, ModelPlan>,
    hft_replay_plans: BTreeMap<String, HftReplayPlan>,
    hft_simulation_plans: BTreeMap<String, HftSimulationPlan>,
    information_summary_plans: BTreeMap<String, (InformationSummaryPlan, InformationEventStore)>,
    conformance_executor: Option<DeterministicConformanceExecutor>,
}

impl ToolGateway {
    /// Creates a gateway. Screen plans are indexed by immutable resource reference.
    ///
    /// # Errors
    ///
    /// Returns an error if the built-in compiler cannot be constructed or plan refs duplicate.
    pub fn new(
        store: SqliteExperimentStore,
        policy: PolicyEngine,
        memory: ResearchMemory,
        plans: Vec<ScreenPlan>,
    ) -> Result<Self, GatewayError> {
        let mut screen_plans = BTreeMap::new();
        for plan in plans {
            let resource_ref = plan.resource_ref.clone();
            if screen_plans.insert(resource_ref.clone(), plan).is_some() {
                return Err(GatewayError::DuplicateScreenPlan(resource_ref));
            }
        }
        Ok(Self {
            store,
            policy,
            compiler: FactorCompiler::builtins()?,
            memory,
            screen_plans,
            novelty_plans: BTreeMap::new(),
            model_plans: BTreeMap::new(),
            hft_replay_plans: BTreeMap::new(),
            hft_simulation_plans: BTreeMap::new(),
            information_summary_plans: BTreeMap::new(),
            conformance_executor: None,
        })
    }

    /// Registers a policy-owned novelty recipe used by `mining.analyze_novelty`.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid recipe or duplicate immutable resource reference.
    pub fn with_novelty_plan(mut self, plan: NoveltyPlan) -> Result<Self, GatewayError> {
        plan.validate()?;
        let reference = plan.resource_ref.clone();
        if self.novelty_plans.insert(reference.clone(), plan).is_some() {
            return Err(GatewayError::DuplicateNoveltyPlan(reference));
        }
        Ok(self)
    }

    /// Registers a policy-owned combination-model recipe used by `mining.fit_model`.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid recipe or duplicate immutable resource reference.
    pub fn with_model_plan(mut self, plan: ModelPlan) -> Result<Self, GatewayError> {
        plan.validate()?;
        let reference = plan.resource_ref.clone();
        if self.model_plans.insert(reference.clone(), plan).is_some() {
            return Err(GatewayError::DuplicateModelPlan(reference));
        }
        Ok(self)
    }

    /// Registers a policy-owned event replay/label recipe used by `hft.replay`.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid replay semantics or a duplicate immutable resource reference.
    pub fn with_hft_replay_plan(mut self, plan: HftReplayPlan) -> Result<Self, GatewayError> {
        plan.validate()?;
        let reference = plan.resource_ref.clone();
        if self
            .hft_replay_plans
            .insert(reference.clone(), plan)
            .is_some()
        {
            return Err(GatewayError::DuplicateHftReplayPlan(reference));
        }
        Ok(self)
    }

    /// Registers a policy-owned order/fill/cost recipe used by `hft.simulate`.
    ///
    /// The referenced replay plan must already be registered so configuration hashes can be
    /// bound before any Agent request is accepted.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid/broken replay binding or a duplicate resource reference.
    pub fn with_hft_simulation_plan(
        mut self,
        plan: HftSimulationPlan,
    ) -> Result<Self, GatewayError> {
        let replay = self
            .hft_replay_plans
            .get(&plan.replay_plan_ref)
            .ok_or_else(|| GatewayError::UnknownHftReplayPlan(plan.replay_plan_ref.clone()))?;
        plan.validate(replay)?;
        let reference = plan.resource_ref.clone();
        if self
            .hft_simulation_plans
            .insert(reference.clone(), plan)
            .is_some()
        {
            return Err(GatewayError::DuplicateHftSimulationPlan(reference));
        }
        Ok(self)
    }

    /// Registers a snapshot-bound event summary plan and its validated immutable facts.
    ///
    /// The Agent request can only name this plan. It cannot inject dates, raw rows, entity filters,
    /// or extractor configuration.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid query semantics, event-store identity mismatch, invalid event
    /// facts, or a duplicate resource reference.
    pub fn with_information_summary_source(
        mut self,
        source: InformationSummarySource,
    ) -> Result<Self, GatewayError> {
        let store = InformationEventStore::new(source.events, source.links, source.signals)?;
        source.plan.validate(&store)?;
        let reference = source.plan.resource_ref.clone();
        if self
            .information_summary_plans
            .insert(reference.clone(), (source.plan, store))
            .is_some()
        {
            return Err(GatewayError::DuplicateInformationSummaryPlan(reference));
        }
        Ok(self)
    }

    /// Enables the Rust deterministic fixture executor for offline conformance runs.
    ///
    /// This explicit mode is intended for CI and orchestration tests, not market research.
    #[must_use]
    pub fn with_conformance_executor(mut self, workspace: impl Into<std::path::PathBuf>) -> Self {
        self.conformance_executor = Some(DeterministicConformanceExecutor::new(
            workspace,
            self.memory.clone(),
        ));
        self
    }

    /// Dispatches one strict Agent tool request.
    ///
    /// Request structs deny unknown fields, so file paths, SQL, dates, inline split plans,
    /// and metric overrides cannot be smuggled into the operation.
    ///
    /// # Errors
    ///
    /// Returns an error for unknown tools, malformed/unauthorized requests, compile failures,
    /// invalid evidence references, policy violations, or persistence failures.
    pub fn call(
        &self,
        tool: &str,
        token: &CapabilityToken,
        source: &str,
    ) -> Result<Value, GatewayError> {
        match tool {
            "research.get_context" => self.get_context(token, &serde_json::from_str(source)?),
            "information.summary" => {
                self.information_summary(token, &serde_json::from_str(source)?)
            }
            "memory.search" => self.search_memory(token, &serde_json::from_str(source)?),
            "candidate.compile" => self.compile_candidate(token, &serde_json::from_str(source)?),
            "mining.optimize" => self.optimize(token, &serde_json::from_str(source)?),
            "mining.advance" => self.advance_mining(token, &serde_json::from_str(source)?),
            "mining.analyze_novelty" => self.analyze_novelty(token, &serde_json::from_str(source)?),
            "mining.fit_model" => self.fit_model(token, &serde_json::from_str(source)?),
            "hft.replay" => self.hft_replay(token, &serde_json::from_str(source)?),
            "hft.simulate" => self.hft_simulate(token, &serde_json::from_str(source)?),
            "experiment.screen" => self.screen(token, &serde_json::from_str(source)?),
            "experiment.evaluate" => self.evaluate(token, &serde_json::from_str(source)?),
            "experiment.get" => self.get_experiment(token, &serde_json::from_str(source)?),
            "candidate.decide" => self.decide(token, &serde_json::from_str(source)?),
            "research.checkpoint" => self.checkpoint(token, &serde_json::from_str(source)?),
            "research.finish" => self.finish(token, &serde_json::from_str(source)?),
            "research.pause" => self.pause(token, &serde_json::from_str(source)?),
            "research.resume" => self.resume(token, &serde_json::from_str(source)?),
            "report.generate" => self.report(token, &serde_json::from_str(source)?),
            _ => Err(GatewayError::UnknownTool(tool.to_owned())),
        }
    }

    fn information_summary(
        &self,
        token: &CapabilityToken,
        request: &InformationSummaryRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        self.policy
            .verify(token, request.run_id, Capability::CatalogReadSummary)?;
        let run = self.store.get_run(request.run_id)?;
        let (plan, store) = self
            .information_summary_plans
            .get(&request.summary_plan_ref)
            .ok_or_else(|| {
                GatewayError::UnknownInformationSummaryPlan(request.summary_plan_ref.clone())
            })?;
        if run.snapshot_id != plan.snapshot_set_id {
            return Err(GatewayError::InformationSnapshotMismatch);
        }
        plan.validate(store)?;
        let summary = store.summarize(&plan.query)?;
        Ok(serde_json::json!({
            "api_version": API_VERSION,
            "run_id": request.run_id,
            "summary_plan_ref": plan.resource_ref,
            "snapshot_set_id": plan.snapshot_set_id,
            "event_store_hash": plan.event_store_hash,
            "summary": summary,
        }))
    }

    fn get_context(
        &self,
        token: &CapabilityToken,
        request: &GetContextRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        self.policy
            .verify(token, request.run_id, Capability::ResearchGetContext)?;
        let run = self.store.get_run(request.run_id)?;
        let budget = self.store.budget_state(request.run_id)?;
        let recent_memory = self.memory.recent(request.run_id, 10)?;
        let checkpoint = self.memory.checkpoint(request.run_id)?;
        let (pareto_frontier, pareto_candidates, _) = self.promotion_pareto(request.run_id)?;
        let mut context = serde_json::json!({
            "api_version": API_VERSION,
            "run": run,
            "budget": budget,
            "recent_memory": recent_memory,
            "checkpoint": checkpoint,
            "pareto_policy": pareto_policy_contract(),
            "pareto_frontier": pareto_frontier,
            "pareto_candidates": pareto_candidates,
            "operator_registry": {
                "mode": "built_in_immutable",
                "compile_tool": "candidate.compile"
            },
            "max_response_bytes": 65536
        });
        let context_digest = hash_canonical_json(&context)?;
        context["context_digest"] = Value::String(context_digest.to_string());
        Ok(context)
    }

    fn search_memory(
        &self,
        token: &CapabilityToken,
        request: &MemorySearchRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        self.policy
            .verify(token, request.run_id, Capability::MemorySearch)?;
        let limit = request.limit.clamp(1, 100);
        let entries = if let Some(family) = request.family_fingerprint {
            self.memory.search_family(family, limit)?
        } else {
            self.memory.recent(request.run_id, limit)?
        };
        Ok(serde_json::to_value(entries)?)
    }

    fn compile_candidate(
        &self,
        token: &CapabilityToken,
        request: &CompileCandidateRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        self.policy
            .verify(token, request.run_id, Capability::CandidateCompile)?;
        let family_fingerprint = factor_family_fingerprint(&request.factor_spec)?;
        let similar_candidates = self.memory.search_family(family_fingerprint, 20)?;
        let source = serde_json::to_string(&request.factor_spec)?;
        let plan = match self.compiler.compile_json(&source) {
            Ok(plan) => plan,
            Err(error) => {
                self.memory.append(&AppendMemory {
                    event_key: format!("compile-rejected:{}", request.idempotency_key),
                    run_id: request.run_id,
                    candidate_id: None,
                    family_fingerprint: Some(family_fingerprint),
                    mechanism_tags: request.hypothesis.mechanism_tags.clone(),
                    status: "compile_rejected".to_owned(),
                    summary: error.to_string(),
                    failure_class: Some(FailureClass::CompileRejected),
                    evidence_refs: vec![],
                })?;
                return Err(GatewayError::Compile(error));
            }
        };
        let run = self.store.get_run(request.run_id)?;
        self.store
            .validate_snapshot_inputs(run.snapshot_id, plan.input_projections.keys())?;
        let candidate = self.store.create_candidate(&CreateCandidate {
            run_id: request.run_id,
            factor_spec_hash: plan.factor_spec_hash,
            family_fingerprint,
            plan_hash: plan.plan_hash,
            actor: "agent".to_owned(),
            trace_id: format!("agent-compile:{}", request.idempotency_key),
            idempotency_key: request.idempotency_key.clone(),
        })?;
        self.memory.save_candidate_plan(candidate.id, &plan)?;
        self.memory.append(&AppendMemory {
            event_key: format!("candidate-compiled:{}", request.idempotency_key),
            run_id: request.run_id,
            candidate_id: Some(candidate.id),
            family_fingerprint: Some(family_fingerprint),
            mechanism_tags: request.hypothesis.mechanism_tags.clone(),
            status: "compiled".to_owned(),
            summary: request.hypothesis.mechanism.clone(),
            failure_class: (!similar_candidates.is_empty())
                .then_some(FailureClass::DuplicateFamily),
            evidence_refs: vec![],
        })?;
        Ok(compile_response(
            candidate.id,
            family_fingerprint,
            &plan,
            &similar_candidates,
        ))
    }

    fn optimize(
        &self,
        token: &CapabilityToken,
        request: &OptimizeRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        self.policy
            .verify(token, request.run_id, Capability::MiningOptimize)?;
        let screen_plan = self.plan(&request.screen_plan_ref)?;
        if screen_plan.view != EvaluationView::Exploration {
            return Err(GatewayError::WrongPlanView);
        }
        let factor_spec =
            fh_ir::FactorSpec::parse_json(&serde_json::to_string(&request.base_factor_spec)?)
                .map_err(fh_mining::MiningError::from)?;
        let batch = ParameterOptimizer.propose(&factor_spec, &request.search_plan)?;
        let study = self
            .store
            .create_mining_study(&fh_experiment::CreateMiningStudy {
                run_id: request.run_id,
                search_plan: request.search_plan.clone(),
                search_batch: batch.clone(),
                objective_metric_id: "rank_ic@1".to_owned(),
                actor: "agent".to_owned(),
                trace_id: format!("agent-mining:{}", request.idempotency_key),
                idempotency_key: request.idempotency_key.clone(),
            })?;
        if study.state != MiningStudyState::BudgetExhausted {
            self.schedule_mining_trials(token, &study, screen_plan)?;
        }
        let study = self.store.get_mining_study(study.id)?;
        let trials = self.store.mining_trials(study.id)?;
        let budget = self.store.budget_state(study.run_id)?;
        Ok(serde_json::json!({
            "study": study,
            "plan_hash": batch.plan_hash,
            "family_fingerprint": batch.family_fingerprint,
            "search_space_size": batch.search_space_size,
            "trials": trials,
            "budget": budget,
        }))
    }

    #[allow(clippy::too_many_lines)]
    fn schedule_mining_trials(
        &self,
        token: &CapabilityToken,
        study: &fh_experiment::MiningStudy,
        screen_plan: &ScreenPlan,
    ) -> Result<(), GatewayError> {
        let trials = self.store.mining_trials(study.id)?;
        for persisted in trials
            .into_iter()
            .filter(|trial| trial.trial.rung == study.current_rung)
        {
            if matches!(
                persisted.state,
                MiningTrialState::Succeeded
                    | MiningTrialState::Failed
                    | MiningTrialState::Cancelled
            ) {
                continue;
            }
            let execution_plan = match self.compiler.compile(&persisted.trial.factor_spec) {
                Ok(plan) => plan,
                Err(error) => {
                    self.store.fail_mining_trial(
                        study.id,
                        persisted.trial.trial_id,
                        "compile_rejected",
                        "optimizer",
                        &format!("agent-mining:{}", study.id),
                    )?;
                    self.memory.append(&AppendMemory {
                        event_key: format!(
                            "mining-compile-rejected:{}:{}",
                            study.id, persisted.trial.trial_id
                        ),
                        run_id: study.run_id,
                        candidate_id: None,
                        family_fingerprint: Some(study.family_fingerprint),
                        mechanism_tags: vec!["optimizer".to_owned()],
                        status: "compile_rejected".to_owned(),
                        summary: error.to_string(),
                        failure_class: Some(FailureClass::CompileRejected),
                        evidence_refs: vec![],
                    })?;
                    continue;
                }
            };
            let candidate = if let Some(candidate_id) = persisted.candidate_id {
                self.store.get_candidate(candidate_id)?
            } else {
                let candidate = match self.store.create_candidate(&CreateCandidate {
                    run_id: study.run_id,
                    factor_spec_hash: execution_plan.factor_spec_hash,
                    family_fingerprint: study.family_fingerprint,
                    plan_hash: execution_plan.plan_hash,
                    actor: "optimizer".to_owned(),
                    trace_id: format!("agent-mining:{}", study.id),
                    idempotency_key: format!(
                        "mining:{}:{}:candidate",
                        study.id, persisted.trial.trial_id
                    ),
                }) {
                    Ok(candidate) => candidate,
                    Err(error @ ExperimentError::BudgetExceeded { .. }) => {
                        self.store.mark_mining_study_budget_exhausted(
                            study.id,
                            "optimizer",
                            &format!("agent-mining:{}", study.id),
                        )?;
                        self.memory.append(&AppendMemory {
                            event_key: format!("mining-budget-exhausted:{}", study.id),
                            run_id: study.run_id,
                            candidate_id: None,
                            family_fingerprint: Some(study.family_fingerprint),
                            mechanism_tags: vec!["optimizer".to_owned()],
                            status: "budget_exhausted".to_owned(),
                            summary: error.to_string(),
                            failure_class: Some(FailureClass::BudgetExhausted),
                            evidence_refs: vec![],
                        })?;
                        break;
                    }
                    Err(error) => return Err(GatewayError::Experiment(error)),
                };
                self.store.link_mining_candidate(&LinkMiningCandidate {
                    study_id: study.id,
                    trial_id: persisted.trial.trial_id,
                    candidate_id: candidate.id,
                    actor: "optimizer".to_owned(),
                    trace_id: format!("agent-mining:{}", study.id),
                })?;
                candidate
            };
            self.memory
                .save_candidate_plan(candidate.id, &execution_plan)?;
            self.memory.append(&AppendMemory {
                event_key: format!("mining-candidate:{}:{}", study.id, persisted.trial.trial_id),
                run_id: study.run_id,
                candidate_id: Some(candidate.id),
                family_fingerprint: Some(study.family_fingerprint),
                mechanism_tags: vec!["optimizer".to_owned()],
                status: "optimizer_trial_compiled".to_owned(),
                summary: format!(
                    "rung={} resource={} parameters={}",
                    persisted.trial.rung,
                    persisted.trial.resource,
                    serde_json::to_string(&persisted.trial.parameters)?
                ),
                failure_class: None,
                evidence_refs: vec![],
            })?;

            let _experiment = match persisted.experiment_id {
                Some(experiment_id) => self.store.get_experiment(experiment_id)?,
                None => match self.create_experiment(
                    token,
                    study.run_id,
                    candidate.id,
                    screen_plan,
                    &format!("mining:{}:{}:screen", study.id, persisted.trial.trial_id),
                ) {
                    Ok(experiment) => {
                        self.store.link_mining_experiment(&LinkMiningExperiment {
                            study_id: study.id,
                            trial_id: persisted.trial.trial_id,
                            experiment_id: experiment.id,
                            actor: "optimizer".to_owned(),
                            trace_id: format!("agent-mining:{}", study.id),
                        })?;
                        experiment
                    }
                    Err(GatewayError::Experiment(ExperimentError::BudgetExceeded { .. })) => {
                        self.store.mark_mining_study_budget_exhausted(
                            study.id,
                            "optimizer",
                            &format!("agent-mining:{}", study.id),
                        )?;
                        break;
                    }
                    Err(error) => return Err(error),
                },
            };
            self.store
                .sync_mining_trial(study.id, persisted.trial.trial_id)?;
        }
        Ok(())
    }

    fn advance_mining(
        &self,
        token: &CapabilityToken,
        request: &AdvanceMiningRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        self.policy
            .verify(token, request.run_id, Capability::MiningOptimize)?;
        let screen_plan = self.plan(&request.screen_plan_ref)?;
        if screen_plan.view != EvaluationView::Exploration {
            return Err(GatewayError::WrongPlanView);
        }
        let original_study = self.store.get_mining_study(request.study_id)?;
        if original_study.run_id != request.run_id {
            return Err(GatewayError::RunMismatch);
        }
        let rung_trials = self
            .store
            .mining_trials(original_study.id)?
            .into_iter()
            .filter(|trial| trial.trial.rung == request.expected_current_rung)
            .collect::<Vec<_>>();
        for trial in &rung_trials {
            if trial.experiment_id.is_some()
                && !matches!(
                    trial.state,
                    MiningTrialState::Succeeded
                        | MiningTrialState::Failed
                        | MiningTrialState::Cancelled
                )
            {
                self.store
                    .sync_mining_trial(original_study.id, trial.trial.trial_id)?;
            }
        }
        let refreshed_trials = self.store.mining_trials(original_study.id)?;
        let rung_trials = refreshed_trials
            .iter()
            .filter(|trial| trial.trial.rung == request.expected_current_rung)
            .collect::<Vec<_>>();
        let all_terminal = !rung_trials.is_empty()
            && rung_trials.iter().all(|trial| {
                matches!(
                    trial.state,
                    MiningTrialState::Succeeded
                        | MiningTrialState::Failed
                        | MiningTrialState::Cancelled
                )
            });
        if !all_terminal {
            return self.mining_response(original_study.id, false);
        }
        let completed = rung_trials
            .iter()
            .filter(|trial| trial.state == MiningTrialState::Succeeded)
            .map(|trial| {
                Ok(CompletedTrial {
                    trial: trial.trial.clone(),
                    objective: trial
                        .objective_value
                        .ok_or(ExperimentError::MiningLineageMismatch)?,
                })
            })
            .collect::<Result<Vec<_>, GatewayError>>()?;
        let next_trials = match original_study.search_plan.strategy {
            SearchStrategy::SuccessiveHalving { .. } if !completed.is_empty() => {
                ParameterOptimizer.advance(&original_study.search_plan, &completed)?
            }
            SearchStrategy::Grid
            | SearchStrategy::Random { .. }
            | SearchStrategy::SuccessiveHalving { .. } => Vec::new(),
        };
        let advanced = self.store.advance_mining_study(&AdvanceMiningStudy {
            study_id: original_study.id,
            expected_current_rung: request.expected_current_rung,
            next_trials,
            actor: "optimizer".to_owned(),
            trace_id: format!("agent-mining-advance:{}", original_study.id),
            idempotency_key: request.idempotency_key.clone(),
        })?;
        if advanced.state == MiningStudyState::Running {
            self.schedule_mining_trials(token, &advanced, screen_plan)?;
        }
        self.mining_response(advanced.id, true)
    }

    fn mining_response(&self, study_id: ObjectId, advanced: bool) -> Result<Value, GatewayError> {
        let study = self.store.get_mining_study(study_id)?;
        let trials = self.store.mining_trials(study_id)?;
        let budget = self.store.budget_state(study.run_id)?;
        Ok(serde_json::json!({
            "study": study,
            "trials": trials,
            "budget": budget,
            "advanced": advanced,
        }))
    }

    fn analyze_novelty(
        &self,
        token: &CapabilityToken,
        request: &AnalyzeNoveltyRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        self.policy
            .verify(token, request.run_id, Capability::MiningAnalyze)?;
        let plan = self
            .novelty_plans
            .get(&request.novelty_plan_ref)
            .ok_or_else(|| GatewayError::UnknownNoveltyPlan(request.novelty_plan_ref.clone()))?;
        Ok(serde_json::to_value(mining_analysis::analyze_study(
            &self.store,
            request.run_id,
            request.study_id,
            plan,
            &request.idempotency_key,
        )?)?)
    }

    fn fit_model(
        &self,
        token: &CapabilityToken,
        request: &FitModelRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        self.policy
            .verify(token, request.run_id, Capability::MiningFitModel)?;
        let plan = self
            .model_plans
            .get(&request.model_plan_ref)
            .ok_or_else(|| GatewayError::UnknownModelPlan(request.model_plan_ref.clone()))?;
        Ok(serde_json::to_value(mining_analysis::fit_study_model(
            &self.store,
            request.run_id,
            request.study_id,
            plan,
            &request.idempotency_key,
        )?)?)
    }

    fn hft_replay(
        &self,
        token: &CapabilityToken,
        request: &HftReplayRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        self.policy
            .verify(token, request.run_id, Capability::HftReplay)?;
        let plan = self
            .hft_replay_plans
            .get(&request.replay_plan_ref)
            .ok_or_else(|| GatewayError::UnknownHftReplayPlan(request.replay_plan_ref.clone()))?;
        let run = self.store.get_run(request.run_id)?;
        let candidate = self.store.get_candidate(request.candidate_id)?;
        if candidate.run_id != run.id {
            return Err(GatewayError::RunMismatch);
        }
        hft::validate_predecessor(
            &self.store,
            request.run_id,
            request.candidate_id,
            request.batch_evidence_id,
            "factor_values",
            &["rank_ic@1"],
        )?;
        let grant = self.policy.experiment_grant(
            token,
            request.run_id,
            EvaluationView::Exploration,
            "agent",
        )?;
        let experiment = self.store.create_experiment(
            &grant,
            &CreateExperiment {
                descriptor: ExperimentDescriptor {
                    run_id: request.run_id,
                    candidate_id: request.candidate_id,
                    snapshot_id: run.snapshot_id,
                    split_plan_hash: plan.split_plan_hash,
                    evaluation_plan_hash: plan.content_hash()?,
                    simulation_policy_hash: None,
                    engine_build_id: plan.engine_build_id.clone(),
                    plan_hash: candidate.plan_hash,
                    view: EvaluationView::Exploration,
                },
                reserve: plan.reserve,
                trace_id: format!("agent-hft-replay:{}", request.idempotency_key),
                idempotency_key: request.idempotency_key.clone(),
            },
        )?;
        Ok(serde_json::to_value(hft::execute_replay(
            &self.store,
            &self.memory,
            &experiment,
            plan,
            request.batch_evidence_id,
        )?)?)
    }

    fn hft_simulate(
        &self,
        token: &CapabilityToken,
        request: &HftSimulateRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        self.policy
            .verify(token, request.run_id, Capability::HftSimulate)?;
        let plan = self
            .hft_simulation_plans
            .get(&request.simulation_plan_ref)
            .ok_or_else(|| {
                GatewayError::UnknownHftSimulationPlan(request.simulation_plan_ref.clone())
            })?;
        let replay_plan = self
            .hft_replay_plans
            .get(&plan.replay_plan_ref)
            .ok_or_else(|| GatewayError::UnknownHftReplayPlan(plan.replay_plan_ref.clone()))?;
        let run = self.store.get_run(request.run_id)?;
        let candidate = self.store.get_candidate(request.candidate_id)?;
        if candidate.run_id != run.id {
            return Err(GatewayError::RunMismatch);
        }
        hft::validate_predecessor(
            &self.store,
            request.run_id,
            request.candidate_id,
            request.replay_evidence_id,
            "replay_checkpoint",
            &["replay_determinism@1", "replay_label_coverage@1"],
        )?;
        let grant = self.policy.experiment_grant(
            token,
            request.run_id,
            EvaluationView::Exploration,
            "agent",
        )?;
        let experiment = self.store.create_experiment(
            &grant,
            &CreateExperiment {
                descriptor: ExperimentDescriptor {
                    run_id: request.run_id,
                    candidate_id: request.candidate_id,
                    snapshot_id: run.snapshot_id,
                    split_plan_hash: plan.split_plan_hash,
                    evaluation_plan_hash: plan.content_hash(replay_plan)?,
                    simulation_policy_hash: Some(hash_canonical_json(&plan.simulation_policy)?),
                    engine_build_id: plan.engine_build_id.clone(),
                    plan_hash: candidate.plan_hash,
                    view: EvaluationView::Exploration,
                },
                reserve: plan.reserve,
                trace_id: format!("agent-hft-simulation:{}", request.idempotency_key),
                idempotency_key: request.idempotency_key.clone(),
            },
        )?;
        Ok(serde_json::to_value(hft::execute_simulation(
            &self.store,
            &experiment,
            replay_plan,
            plan,
            request.replay_evidence_id,
        )?)?)
    }

    fn screen(
        &self,
        token: &CapabilityToken,
        request: &ScreenRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        let plan = self.plan(&request.screen_plan_ref)?;
        if plan.view != EvaluationView::Exploration {
            return Err(GatewayError::WrongPlanView);
        }
        let experiment = self.create_experiment(
            token,
            request.run_id,
            request.candidate_id,
            plan,
            &request.idempotency_key,
        )?;
        Ok(serde_json::to_value(experiment)?)
    }

    fn evaluate(
        &self,
        token: &CapabilityToken,
        request: &EvaluateRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        for evidence_id in &request.evidence_refs {
            let evidence = self.store.get_evidence(*evidence_id)?;
            let experiment = self.store.get_experiment(evidence.experiment_id)?;
            if !evidence.healthy
                || evidence.run_id != request.run_id
                || evidence.candidate_id != request.candidate_id
                || experiment.state != fh_experiment::ExperimentState::Succeeded
            {
                return Err(GatewayError::InvalidEvidence(*evidence_id));
            }
        }
        let expected_view = match request.level {
            EvaluationLevel::Selection => EvaluationView::Selection,
            EvaluationLevel::LockedTest => EvaluationView::LockedTest,
        };
        let plan = self
            .screen_plans
            .values()
            .find(|plan| plan.view == expected_view)
            .ok_or(GatewayError::MissingPlanForView(expected_view))?;
        let experiment = self.create_experiment(
            token,
            request.run_id,
            request.candidate_id,
            plan,
            &request.idempotency_key,
        )?;
        Ok(serde_json::to_value(experiment)?)
    }

    fn get_experiment(
        &self,
        token: &CapabilityToken,
        request: &GetExperimentRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        let experiment = self.store.get_experiment(request.experiment_id)?;
        if experiment.descriptor.run_id != request.run_id {
            return Err(GatewayError::RunMismatch);
        }
        self.policy
            .experiment_grant(token, request.run_id, experiment.descriptor.view, "agent")?;
        let evidence = experiment
            .evidence_id
            .map(|id| self.store.get_evidence(id))
            .transpose()?
            .map(|record| fh_policy::filter_evidence(&record.bundle));
        Ok(serde_json::json!({
            "experiment": experiment,
            "evidence": evidence,
        }))
    }

    fn create_experiment(
        &self,
        token: &CapabilityToken,
        run_id: ObjectId,
        candidate_id: ObjectId,
        plan: &ScreenPlan,
        idempotency_key: &str,
    ) -> Result<Experiment, GatewayError> {
        let run = self.store.get_run(run_id)?;
        let candidate = self.store.get_candidate(candidate_id)?;
        if candidate.run_id != run_id {
            return Err(GatewayError::RunMismatch);
        }
        let grant = self
            .policy
            .experiment_grant(token, run_id, plan.view, "agent")?;
        let experiment = self.store.create_experiment(
            &grant,
            &CreateExperiment {
                descriptor: ExperimentDescriptor {
                    run_id,
                    candidate_id,
                    snapshot_id: run.snapshot_id,
                    split_plan_hash: plan.split_plan_hash,
                    evaluation_plan_hash: plan.evaluation_plan_hash,
                    simulation_policy_hash: plan.simulation_policy_hash,
                    engine_build_id: plan.engine_build_id.clone(),
                    plan_hash: candidate.plan_hash,
                    view: plan.view,
                },
                reserve: plan.reserve,
                trace_id: format!("agent-experiment:{idempotency_key}"),
                idempotency_key: idempotency_key.to_owned(),
            },
        )?;
        match &self.conformance_executor {
            Some(executor) => Ok(executor.execute(&self.store, &experiment)?),
            None => Ok(experiment),
        }
    }

    #[allow(clippy::too_many_lines)]
    fn decide(
        &self,
        token: &CapabilityToken,
        request: &DecideRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        self.policy
            .verify(token, request.run_id, Capability::CandidateDecide)?;
        let promotion_authorization = if request.action == DecisionAction::RequestPromotion {
            let validation_state_hash = self.store.promotion_state_hash(request.run_id)?;
            let mut passed_selection = false;
            let is_model_candidate = self.store.model_candidate(request.candidate_id)?.is_some();
            let mut passed_model_gates = !is_model_candidate;
            let requires_execution =
                self.candidate_requires_execution_validation(request.candidate_id)?;
            let mut passed_replay_gates = !requires_execution;
            let mut passed_simulation_gates = !requires_execution;
            for evidence_id in &request.evidence_refs {
                let evidence = self.store.get_evidence(*evidence_id)?;
                if evidence.run_id == request.run_id
                    && evidence.candidate_id == request.candidate_id
                    && evidence.healthy
                    && evidence.bundle.view == EvaluationView::Selection
                    && fh_policy::promotion_verdict(&evidence.bundle).passed
                {
                    passed_selection = true;
                }
                if is_model_candidate
                    && evidence.run_id == request.run_id
                    && evidence.candidate_id == request.candidate_id
                    && evidence.healthy
                    && evidence.bundle.view == EvaluationView::Exploration
                    && [
                        "training_correlation@1",
                        "combination_turnover@1",
                        "combination_cost@1",
                    ]
                    .iter()
                    .all(|required| {
                        evidence
                            .bundle
                            .metrics
                            .iter()
                            .any(|metric| metric.metric_id == *required && metric.valid)
                    })
                    && fh_policy::promotion_verdict(&evidence.bundle).passed
                {
                    passed_model_gates = true;
                }
                if requires_execution
                    && evidence.run_id == request.run_id
                    && evidence.candidate_id == request.candidate_id
                    && evidence.healthy
                    && evidence.bundle.view == EvaluationView::Exploration
                    && fh_policy::promotion_verdict(&evidence.bundle).passed
                {
                    let replay_metrics = [
                        "replay_label_coverage@1",
                        "replay_prediction_correlation@1",
                        "replay_quality_rate@1",
                        "replay_determinism@1",
                    ];
                    let simulation_metrics = [
                        "execution_fill_ratio@1",
                        "execution_turnover@1",
                        "execution_fee_rate@1",
                        "execution_slippage_bps@1",
                        "execution_adverse_selection_bps@1",
                        "execution_capacity_notional@1",
                        "execution_replay_bound@1",
                    ];
                    if replay_metrics.iter().all(|required| {
                        evidence
                            .bundle
                            .metrics
                            .iter()
                            .any(|metric| metric.metric_id == *required && metric.valid)
                    }) {
                        let manifest = self
                            .store
                            .verified_artifact_manifest(evidence.experiment_id)?;
                        passed_replay_gates = manifest
                            .outputs
                            .iter()
                            .any(|output| output.role == "replay_checkpoint");
                    }
                    if simulation_metrics.iter().all(|required| {
                        evidence
                            .bundle
                            .metrics
                            .iter()
                            .any(|metric| metric.metric_id == *required && metric.valid)
                    }) {
                        let manifest = self
                            .store
                            .verified_artifact_manifest(evidence.experiment_id)?;
                        passed_simulation_gates = manifest
                            .outputs
                            .iter()
                            .any(|output| output.role == "simulation_result");
                    }
                }
            }
            if !passed_selection
                || !passed_model_gates
                || !passed_replay_gates
                || !passed_simulation_gates
            {
                return Err(GatewayError::PromotionEvidenceRequired);
            }
            let (frontier, _, state_hash) = self.promotion_pareto(request.run_id)?;
            if state_hash != validation_state_hash {
                return Err(GatewayError::Experiment(
                    ExperimentError::PromotionStateChanged,
                ));
            }
            if !frontier.contains(&request.candidate_id) {
                return Err(GatewayError::CandidateNotOnParetoFrontier(
                    request.candidate_id,
                ));
            }
            Some(PromotionAuthorization {
                run_id: request.run_id,
                candidate_id: request.candidate_id,
                policy_version: PARETO_POLICY_VERSION.to_owned(),
                state_hash,
                frontier,
            })
        } else {
            None
        };
        let decision_request = Decision {
            id: None,
            run_id: request.run_id,
            candidate_id: request.candidate_id,
            action: request.action,
            evidence_refs: request.evidence_refs.clone(),
            reasoning_summary: request.reasoning_summary.clone(),
            next_hypothesis_delta: request.next_hypothesis_delta.clone(),
            confidence: request.confidence,
            actor: "agent".to_owned(),
            trace_id: format!("agent-decision:{}", request.idempotency_key),
            idempotency_key: request.idempotency_key.clone(),
            created_at: None,
        };
        let decision = if let Some(authorization) = promotion_authorization {
            self.store
                .append_promotion_decision(&decision_request, &authorization)?
        } else {
            self.store.append_decision(&decision_request)?
        };
        let decision_id = decision.id.ok_or(GatewayError::MissingServerIdentity)?;
        let factor_version = if request.action == DecisionAction::RequestPromotion {
            Some(
                self.store
                    .factor_version_for_candidate(request.candidate_id)?
                    .ok_or(GatewayError::MissingPromotedFactorVersion)?,
            )
        } else {
            None
        };
        let candidate = self.store.get_candidate(request.candidate_id)?;
        let failure_class = matches!(
            request.action,
            DecisionAction::Reject | DecisionAction::Refine
        )
        .then_some(FailureClass::EvidenceGateFailed);
        self.memory.append(&AppendMemory {
            event_key: format!("decision:{decision_id}"),
            run_id: request.run_id,
            candidate_id: Some(request.candidate_id),
            family_fingerprint: Some(candidate.family_fingerprint),
            mechanism_tags: vec![],
            status: request.action.as_str().to_owned(),
            summary: request.reasoning_summary.clone(),
            failure_class,
            evidence_refs: request.evidence_refs.clone(),
        })?;
        self.memory.save_checkpoint(
            request.run_id,
            request.agent_round,
            request.context_digest,
            Some(decision_id),
            request.no_improvement_rounds,
            "running",
        )?;
        let mut response = serde_json::to_value(decision)?;
        if let Some(version) = factor_version {
            response
                .as_object_mut()
                .ok_or(GatewayError::InvalidResponseShape)?
                .insert("factor_version".to_owned(), serde_json::to_value(version)?);
        }
        Ok(response)
    }

    fn checkpoint(
        &self,
        token: &CapabilityToken,
        request: &CheckpointRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        self.policy
            .verify(token, request.run_id, Capability::ResearchGetContext)?;
        let checkpoint = self.memory.save_checkpoint(
            request.run_id,
            request.round,
            request.context_digest,
            request.last_decision_id,
            request.no_improvement_rounds,
            &request.state,
        )?;
        Ok(serde_json::to_value(checkpoint)?)
    }

    fn finish(
        &self,
        token: &CapabilityToken,
        request: &FinishRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        self.policy
            .verify(token, request.run_id, Capability::ResearchGetContext)?;
        if !matches!(
            request.state,
            ResearchRunState::Completed
                | ResearchRunState::BudgetExhausted
                | ResearchRunState::Failed
        ) {
            return Err(GatewayError::InvalidFinishState);
        }
        if self.store.budget_state(request.run_id)?.reserved != BudgetAmounts::default() {
            return Err(GatewayError::ActiveReservations);
        }
        let run = self.store.transition_run(&TransitionRun {
            run_id: request.run_id,
            state: request.state,
            reason: request.reason.clone(),
            actor: "agent-orchestrator".to_owned(),
            trace_id: format!("agent-finish:{}", request.idempotency_key),
            idempotency_key: request.idempotency_key.clone(),
        })?;
        Ok(serde_json::to_value(run)?)
    }

    fn pause(
        &self,
        token: &CapabilityToken,
        request: &LifecycleRequest,
    ) -> Result<Value, GatewayError> {
        self.transition_lifecycle(token, request, ResearchRunState::Paused, "pause")
    }

    fn resume(
        &self,
        token: &CapabilityToken,
        request: &LifecycleRequest,
    ) -> Result<Value, GatewayError> {
        self.transition_lifecycle(token, request, ResearchRunState::Running, "resume")
    }

    fn transition_lifecycle(
        &self,
        token: &CapabilityToken,
        request: &LifecycleRequest,
        state: ResearchRunState,
        operation: &str,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        self.policy
            .verify(token, request.run_id, Capability::ResearchGetContext)?;
        let run = self.store.transition_run(&TransitionRun {
            run_id: request.run_id,
            state,
            reason: request.reason.clone(),
            actor: "agent-orchestrator".to_owned(),
            trace_id: format!("agent-{operation}:{}", request.idempotency_key),
            idempotency_key: request.idempotency_key.clone(),
        })?;
        Ok(serde_json::to_value(run)?)
    }

    fn report(
        &self,
        token: &CapabilityToken,
        request: &ReportRequest,
    ) -> Result<Value, GatewayError> {
        validate_version(&request.api_version)?;
        self.policy
            .verify(token, request.run_id, Capability::ReportGenerate)?;
        let mining_studies = self.store.mining_studies_for_run(request.run_id)?;
        let mining_trials = mining_studies
            .iter()
            .map(|study| self.store.mining_trials(study.id))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        let candidates = self.store.candidates_for_run(request.run_id)?;
        let experiments = self.store.experiments_for_run(request.run_id)?;
        let attempts = self.store.attempts_for_run(request.run_id)?;
        let evidence = self.store.evidence_for_run(request.run_id)?;
        let decisions = self.store.decisions_for_run(request.run_id)?;
        let factor_versions = self.store.factor_versions_for_run(request.run_id)?;
        let audit = self.store.audit_events_for_run(request.run_id)?;
        let experiment_reuse = audit
            .iter()
            .filter(|event| {
                matches!(
                    event.action.as_str(),
                    "experiment.idempotency_reused" | "experiment.cache_reused"
                ) && experiments
                    .iter()
                    .any(|experiment| experiment.id == event.object_id)
            })
            .cloned()
            .collect::<Vec<_>>();
        let (pareto_frontier, pareto_candidates, _) = self.promotion_pareto(request.run_id)?;
        Ok(serde_json::json!({
            "run": self.store.get_run(request.run_id)?,
            "budget": self.store.budget_state(request.run_id)?,
            "candidates": candidates,
            "experiments": experiments,
            "attempts": attempts,
            "evidence": evidence,
            "decisions": decisions,
            "factor_versions": factor_versions,
            "pareto_policy": pareto_policy_contract(),
            "pareto_frontier": pareto_frontier,
            "pareto_candidates": pareto_candidates,
            "experiment_reuse": experiment_reuse,
            "mining_studies": mining_studies,
            "mining_trials": mining_trials,
            "model_candidates": self.store.model_candidates_for_run(request.run_id)?,
            "memory": self.memory.recent(request.run_id, 500)?,
            "checkpoint": self.memory.checkpoint(request.run_id)?,
            "audit": audit,
        }))
    }

    fn plan(&self, reference: &str) -> Result<&ScreenPlan, GatewayError> {
        self.screen_plans
            .get(reference)
            .ok_or_else(|| GatewayError::UnknownScreenPlan(reference.to_owned()))
    }

    fn candidate_requires_execution_validation(
        &self,
        candidate_id: ObjectId,
    ) -> Result<bool, GatewayError> {
        if let Some(model) = self.store.model_candidate(candidate_id)? {
            for component in model.components {
                if execution_plan_is_hft(&self.memory.candidate_plan(component.candidate_id)?) {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        Ok(execution_plan_is_hft(
            &self.memory.candidate_plan(candidate_id)?,
        ))
    }

    /// Computes the policy-owned frontier from healthy, passing Selection Evidence.
    ///
    /// The metric precedence and aggregation are fixed by `promotion-pareto@1`; Agent input
    /// cannot add dimensions, provide values, or collapse the dimensions into a scalar score.
    fn promotion_pareto(
        &self,
        run_id: ObjectId,
    ) -> Result<(Vec<ObjectId>, Vec<ParetoCandidate>, ContentHash), GatewayError> {
        for _ in 0..3 {
            let before = self.store.promotion_state_hash(run_id)?;
            let dimensions = self.promotion_dimensions(run_id)?;
            let after = self.store.promotion_state_hash(run_id)?;
            if before == after {
                return Ok((pareto_frontier(&dimensions), dimensions, after));
            }
        }
        Err(GatewayError::Experiment(
            ExperimentError::PromotionStateChanged,
        ))
    }

    fn promotion_dimensions(&self, run_id: ObjectId) -> Result<Vec<ParetoCandidate>, GatewayError> {
        let evidence = self.store.evidence_for_run(run_id)?;
        let candidates = self.store.candidates_for_run(run_id)?;
        let mut dimensions = Vec::new();
        for candidate in candidates {
            if candidate.state == CandidateState::Rejected {
                continue;
            }
            let candidate_evidence = evidence
                .iter()
                .filter(|record| record.candidate_id == candidate.id && record.healthy)
                .collect::<Vec<_>>();
            let selection = candidate_evidence
                .iter()
                .copied()
                .filter(|record| {
                    record.bundle.view == EvaluationView::Selection
                        && fh_policy::promotion_verdict(&record.bundle).passed
                })
                .collect::<Vec<_>>();
            if selection.is_empty() {
                continue;
            }

            let predictive_power = preferred_metric(
                &selection,
                &["rank_ic@1", "ic@1", "replay_prediction_correlation@1"],
            )
            .or_else(|| preferred_metric(&candidate_evidence, &["replay_prediction_correlation@1"]))
            .unwrap_or(0.0);
            let stability = preferred_metric(&selection, &["subperiod_stability@1"])
                .unwrap_or_else(|| {
                    selection
                        .iter()
                        .map(|record| record.bundle.coverage)
                        .max_by(f64::total_cmp)
                        .unwrap_or(0.0)
                });
            let turnover = metric_penalty(
                &candidate_evidence,
                &[
                    "turnover@1",
                    "combination_turnover@1",
                    "execution_turnover@1",
                ],
            );
            let cost = metric_penalty(
                &candidate_evidence,
                &[
                    "combination_cost@1",
                    "execution_fee_rate@1",
                    "execution_slippage_bps@1",
                    "execution_adverse_selection_bps@1",
                ],
            );
            let capacity = preferred_metric(
                &candidate_evidence,
                &["capacity@1", "execution_capacity_notional@1"],
            );
            let mut novelty = preferred_metric(
                &candidate_evidence,
                &["novelty@1", "residual_information@1"],
            );
            let complexity = if let Some(model) = self.store.model_candidate(candidate.id)? {
                let mut component_novelty = Vec::new();
                for component in &model.components {
                    let record = self.store.get_evidence(component.novelty_evidence_id)?;
                    if record.healthy
                        && let Some(value) =
                            preferred_metric(&[&record], &["novelty@1", "residual_information@1"])
                    {
                        component_novelty.push(value);
                    }
                }
                let component_novelty = component_novelty.into_iter().min_by(f64::total_cmp);
                if let Some(component_novelty) = component_novelty {
                    novelty = Some(novelty.unwrap_or(0.0).max(component_novelty));
                }
                f64::from(u32::try_from(model.model.coefficients.len()).unwrap_or(u32::MAX))
            } else {
                f64::from(
                    u32::try_from(self.memory.candidate_plan(candidate.id)?.nodes.len())
                        .unwrap_or(u32::MAX),
                )
            };
            dimensions.push(ParetoCandidate {
                candidate_id: candidate.id,
                predictive_power,
                stability,
                turnover,
                cost,
                capacity,
                novelty,
                complexity,
            });
        }
        Ok(dimensions)
    }
}

fn preferred_metric(
    records: &[&fh_experiment::EvidenceRecord],
    metric_ids: &[&str],
) -> Option<f64> {
    metric_ids.iter().find_map(|metric_id| {
        records
            .iter()
            .flat_map(|record| &record.bundle.metrics)
            .filter(|metric| metric.valid && metric.metric_id == *metric_id)
            .filter_map(|metric| metric.value)
            .max_by(f64::total_cmp)
    })
}

fn metric_penalty(records: &[&fh_experiment::EvidenceRecord], metric_ids: &[&str]) -> Option<f64> {
    let values = metric_ids
        .iter()
        .filter_map(|metric_id| {
            records
                .iter()
                .flat_map(|record| &record.bundle.metrics)
                .filter(|metric| metric.valid && metric.metric_id == *metric_id)
                .filter_map(|metric| metric.value)
                .map(f64::abs)
                .max_by(f64::total_cmp)
        })
        .collect::<Vec<_>>();
    (!values.is_empty()).then(|| values.into_iter().sum())
}

fn pareto_policy_contract() -> Value {
    serde_json::json!({
        "version": PARETO_POLICY_VERSION,
        "eligibility": "healthy_passing_selection_evidence",
        "maximize": ["predictive_power", "stability", "capacity", "novelty"],
        "minimize": ["turnover", "cost", "complexity"],
        "metric_precedence": {
            "predictive_power": ["rank_ic@1", "ic@1", "replay_prediction_correlation@1"],
            "stability": ["subperiod_stability@1", "selection_coverage"],
            "turnover": [
                "turnover@1",
                "combination_turnover@1",
                "execution_turnover@1"
            ],
            "cost": [
                "combination_cost@1",
                "execution_fee_rate@1",
                "execution_slippage_bps@1",
                "execution_adverse_selection_bps@1"
            ],
            "capacity": ["capacity@1", "execution_capacity_notional@1"],
            "novelty": ["novelty@1", "residual_information@1"],
            "complexity": ["plan_node_count", "model_coefficient_count"]
        },
        "missing_value_policy": {
            "turnover": "null_as_worst_finite",
            "cost": "null_as_worst_finite",
            "capacity": "null_as_zero",
            "novelty": "null_as_zero"
        }
    })
}

fn execution_plan_is_hft(plan: &ExecutionPlan) -> bool {
    plan.input_projections
        .keys()
        .any(|dataset| matches!(dataset.as_str(), "dataset:trades@v1" | "dataset:quotes@v1"))
}

fn compile_response(
    candidate_id: ObjectId,
    family_fingerprint: ContentHash,
    plan: &ExecutionPlan,
    similar_candidates: &[MemoryEntry],
) -> Value {
    serde_json::json!({
        "candidate_id": candidate_id,
        "state": "compiled",
        "factor_spec_hash": plan.factor_spec_hash,
        "family_fingerprint": family_fingerprint,
        "plan_hash": plan.plan_hash,
        "diagnostics": [],
        "estimated_resources": {
            "state_bytes_per_instrument": plan.required_history.state_bytes,
            "warmup_observations": plan.inferred_warmup_observations,
            "warmup_duration_ns": plan.inferred_warmup_duration_ns,
        },
        "similar_candidates": similar_candidates,
    })
}

fn validate_version(version: &str) -> Result<(), GatewayError> {
    if version != API_VERSION {
        return Err(GatewayError::UnsupportedApiVersion(version.to_owned()));
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GetContextRequest {
    api_version: String,
    run_id: ObjectId,
    #[serde(default)]
    focus: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InformationSummaryRequest {
    api_version: String,
    run_id: ObjectId,
    summary_plan_ref: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OptimizeRequest {
    api_version: String,
    run_id: ObjectId,
    base_factor_spec: Value,
    search_plan: SearchPlan,
    screen_plan_ref: String,
    idempotency_key: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AdvanceMiningRequest {
    api_version: String,
    run_id: ObjectId,
    study_id: ObjectId,
    expected_current_rung: u32,
    screen_plan_ref: String,
    idempotency_key: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AnalyzeNoveltyRequest {
    api_version: String,
    run_id: ObjectId,
    study_id: ObjectId,
    novelty_plan_ref: String,
    idempotency_key: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FitModelRequest {
    api_version: String,
    run_id: ObjectId,
    study_id: ObjectId,
    model_plan_ref: String,
    idempotency_key: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HftReplayRequest {
    api_version: String,
    run_id: ObjectId,
    candidate_id: ObjectId,
    batch_evidence_id: ObjectId,
    replay_plan_ref: String,
    idempotency_key: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HftSimulateRequest {
    api_version: String,
    run_id: ObjectId,
    candidate_id: ObjectId,
    replay_evidence_id: ObjectId,
    simulation_plan_ref: String,
    idempotency_key: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MemorySearchRequest {
    api_version: String,
    run_id: ObjectId,
    family_fingerprint: Option<ContentHash>,
    #[serde(default = "default_limit")]
    limit: u32,
}

const fn default_limit() -> u32 {
    20
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Hypothesis {
    mechanism: String,
    expected_sign: String,
    horizon: String,
    #[serde(default)]
    regime: Vec<String>,
    falsification: String,
    #[serde(default)]
    mechanism_tags: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CompileCandidateRequest {
    api_version: String,
    run_id: ObjectId,
    hypothesis: Hypothesis,
    factor_spec: Value,
    idempotency_key: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScreenRequest {
    api_version: String,
    run_id: ObjectId,
    candidate_id: ObjectId,
    screen_plan_ref: String,
    idempotency_key: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum EvaluationLevel {
    Selection,
    LockedTest,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EvaluateRequest {
    api_version: String,
    run_id: ObjectId,
    candidate_id: ObjectId,
    level: EvaluationLevel,
    evidence_refs: Vec<ObjectId>,
    reason: String,
    idempotency_key: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GetExperimentRequest {
    api_version: String,
    run_id: ObjectId,
    experiment_id: ObjectId,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DecideRequest {
    api_version: String,
    run_id: ObjectId,
    candidate_id: ObjectId,
    action: DecisionAction,
    evidence_refs: Vec<ObjectId>,
    reasoning_summary: String,
    next_hypothesis_delta: Option<String>,
    confidence: Confidence,
    agent_round: u32,
    context_digest: ContentHash,
    no_improvement_rounds: u32,
    idempotency_key: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckpointRequest {
    api_version: String,
    run_id: ObjectId,
    round: u32,
    context_digest: ContentHash,
    last_decision_id: Option<ObjectId>,
    no_improvement_rounds: u32,
    state: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FinishRequest {
    api_version: String,
    run_id: ObjectId,
    state: ResearchRunState,
    reason: String,
    idempotency_key: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LifecycleRequest {
    api_version: String,
    run_id: ObjectId,
    reason: String,
    idempotency_key: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReportRequest {
    api_version: String,
    run_id: ObjectId,
}

/// Strict Agent tool gateway failure.
#[derive(Debug, Error)]
pub enum GatewayError {
    #[error("tool request JSON failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("factor compilation failed: {0}")]
    Compile(#[from] CompileError),
    #[error("experiment service failed: {0}")]
    Experiment(#[from] ExperimentError),
    #[error("policy authorization failed: {0}")]
    Policy(#[from] PolicyError),
    #[error("research memory failed: {0}")]
    Memory(#[from] MemoryError),
    #[error("offline conformance execution failed: {0}")]
    ConformanceExecutor(#[from] ConformanceExecutorError),
    #[error("factor mining failed: {0}")]
    Mining(#[from] fh_mining::MiningError),
    #[error("trusted mining analysis failed: {0}")]
    MiningAnalysis(#[from] MiningAnalysisError),
    #[error("trusted HFT replay/simulation failed: {0}")]
    Hft(#[from] HftError),
    #[error("information event validation/query failed: {0}")]
    Information(#[from] fh_data::InformationError),
    #[error("canonical tool hashing failed: {0}")]
    Canonical(#[from] fh_types::CanonicalJsonError),
    #[error("unknown Agent tool '{0}'")]
    UnknownTool(String),
    #[error("unsupported API version '{0}'")]
    UnsupportedApiVersion(String),
    #[error("duplicate screen plan '{0}'")]
    DuplicateScreenPlan(String),
    #[error("duplicate novelty plan '{0}'")]
    DuplicateNoveltyPlan(String),
    #[error("duplicate model plan '{0}'")]
    DuplicateModelPlan(String),
    #[error("duplicate HFT replay plan '{0}'")]
    DuplicateHftReplayPlan(String),
    #[error("duplicate HFT simulation plan '{0}'")]
    DuplicateHftSimulationPlan(String),
    #[error("duplicate information summary plan '{0}'")]
    DuplicateInformationSummaryPlan(String),
    #[error("unknown screen plan '{0}'")]
    UnknownScreenPlan(String),
    #[error("unknown novelty plan '{0}'")]
    UnknownNoveltyPlan(String),
    #[error("unknown model plan '{0}'")]
    UnknownModelPlan(String),
    #[error("unknown HFT replay plan '{0}'")]
    UnknownHftReplayPlan(String),
    #[error("unknown HFT simulation plan '{0}'")]
    UnknownHftSimulationPlan(String),
    #[error("unknown information summary plan '{0}'")]
    UnknownInformationSummaryPlan(String),
    #[error("information summary plan is invalid")]
    InvalidInformationSummaryPlan,
    #[error("information event store identity does not match its summary plan")]
    InformationStoreIdentityMismatch,
    #[error("information summary plan is not bound to the Research Run snapshot set")]
    InformationSnapshotMismatch,
    #[error("no configured plan for {0:?}")]
    MissingPlanForView(EvaluationView),
    #[error("screen tool requires an exploration plan")]
    WrongPlanView,
    #[error("request run/candidate ownership mismatch")]
    RunMismatch,
    #[error("evidence {0} is not healthy succeeded evidence for this candidate")]
    InvalidEvidence(ObjectId),
    #[error("server did not return a decision identity")]
    MissingServerIdentity,
    #[error("promotion transaction did not return a Factor Version")]
    MissingPromotedFactorVersion,
    #[error("internal tool response is not a JSON object")]
    InvalidResponseShape,
    #[error("research.finish only accepts completed, budget_exhausted, or failed")]
    InvalidFinishState,
    #[error("research run still has active budget reservations")]
    ActiveReservations,
    #[error("request_promotion requires healthy selection Evidence that passes policy gates")]
    PromotionEvidenceRequired,
    #[error("candidate {0} is not on the current policy-owned Pareto frontier")]
    CandidateNotOnParetoFrontier(ObjectId),
}

impl GatewayError {
    /// Converts a tool failure into the stable transport-neutral error contract.
    #[must_use]
    pub fn envelope(&self) -> ErrorEnvelope {
        if let Self::Experiment(error) = self {
            return error.envelope();
        }
        let (code, category, retryable, impact, next_step) = match self {
            Self::Policy(_) => (
                ErrorCode::CapabilityDenied,
                ErrorCategory::Authorization,
                false,
                "the Agent tool operation was not authorized",
                "request only capabilities granted to this run and policy",
            ),
            Self::Memory(_) => (
                ErrorCode::StorageFailed,
                ErrorCategory::Storage,
                true,
                "the Agent checkpoint or research memory write did not commit",
                "restore storage availability and retry with the same idempotency key",
            ),
            Self::ConformanceExecutor(_)
            | Self::MiningAnalysis(_)
            | Self::Hft(_)
            | Self::Mining(_) => (
                ErrorCode::ExecutionFailed,
                ErrorCategory::Execution,
                false,
                "no succeeded Experiment/Evidence fact was published",
                "inspect the safe diagnostic and revise the candidate or governed plan",
            ),
            Self::Information(_) => (
                ErrorCode::DataQualityRejected,
                ErrorCategory::DataQuality,
                false,
                "the event summary was not returned from invalid or ambiguous event facts",
                "repair the event/link/signal snapshot or select another sealed snapshot set",
            ),
            Self::RunMismatch
            | Self::InvalidEvidence(_)
            | Self::ActiveReservations
            | Self::PromotionEvidenceRequired
            | Self::CandidateNotOnParetoFrontier(_)
            | Self::InformationSnapshotMismatch => (
                ErrorCode::StateConflict,
                ErrorCategory::Conflict,
                false,
                "the requested state transition did not commit",
                "refresh run context and reference current healthy Evidence",
            ),
            Self::Json(_)
            | Self::Compile(_)
            | Self::Canonical(_)
            | Self::UnknownTool(_)
            | Self::UnsupportedApiVersion(_)
            | Self::UnknownScreenPlan(_)
            | Self::UnknownNoveltyPlan(_)
            | Self::UnknownModelPlan(_)
            | Self::UnknownHftReplayPlan(_)
            | Self::UnknownHftSimulationPlan(_)
            | Self::UnknownInformationSummaryPlan(_)
            | Self::InvalidInformationSummaryPlan
            | Self::MissingPlanForView(_)
            | Self::WrongPlanView
            | Self::InvalidFinishState => (
                ErrorCode::ValidationFailed,
                ErrorCategory::Validation,
                false,
                "the tool request was rejected before a new fact was committed",
                "correct the typed request or use a policy-owned plan reference",
            ),
            Self::DuplicateScreenPlan(_)
            | Self::DuplicateNoveltyPlan(_)
            | Self::DuplicateModelPlan(_)
            | Self::DuplicateHftReplayPlan(_)
            | Self::DuplicateHftSimulationPlan(_)
            | Self::DuplicateInformationSummaryPlan(_)
            | Self::InformationStoreIdentityMismatch
            | Self::MissingServerIdentity
            | Self::MissingPromotedFactorVersion
            | Self::InvalidResponseShape => (
                ErrorCode::InternalInvariantViolation,
                ErrorCategory::Internal,
                false,
                "the gateway configuration or internal response invariant failed",
                "preserve the trace ID and report the invariant to the operator",
            ),
            Self::Experiment(_) => unreachable!("handled above"),
        };
        ErrorEnvelope::new(code, category, self.to_string(), retryable).with_details(
            serde_json::json!({
                "impact": impact,
                "next_step": next_step,
            }),
        )
    }
}

#[cfg(test)]
mod tests;
