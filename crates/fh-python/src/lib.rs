use std::str::FromStr;

use fh_agent_api::{
    HftReplayPlan, HftSimulationPlan, InformationSummarySource, ModelPlan, NoveltyPlan, ScreenPlan,
    ToolGateway,
};
use fh_compiler::FactorCompiler;
use fh_data::{
    DecisionRow, EventDecisionPoint, EventEntityLink, EventFeaturePlan, EventQuery, EventSignal,
    InformationEvent, InformationEventStore, VersionedRow, builtin_descriptors, load_manifest,
    materialize_golden_fixtures, point_in_time_asof_join,
};
use fh_eval::{EvaluationPlan, SplitPlan};
use fh_experiment::{
    AccessGrant, BeginAttempt, CancelExperiment, CommitResult, CreateCandidate, CreateExperiment,
    CreateRun, DataSnapshotSetManifest, DataSnapshotSetMember, Decision, RegisterDataSnapshot,
    RegisterDataSnapshotSet, SqliteExperimentStore, TransitionFactorVersion,
};
use fh_labels::{LabelEngine, LabelSpec, PriceObservation};
use fh_mining::{
    FactorSeries, ModelFitRequest, ModelFitter, MutationPlan, NoveltyAnalyzer, ParameterOptimizer,
    SearchPlan, TypedGrammarMutator, WalkForwardFold,
};
use fh_policy::{Capability, PolicyConfig, PolicyEngine};
use fh_schema::SchemaDocument;
use fh_types::{
    ContentHash, ErrorCategory, ErrorCode, ErrorEnvelope, ObjectId, canonical_json as canonicalize,
    hash_canonical_json,
};
use pyo3::{create_exception, exceptions::PyValueError, prelude::*};
use serde_json::Value;

create_exception!(_native, FactorHarnessError, PyValueError);
create_exception!(_native, ValidationError, FactorHarnessError);
create_exception!(_native, AuthorizationError, FactorHarnessError);
create_exception!(_native, BudgetExceededError, FactorHarnessError);
create_exception!(_native, ConflictError, FactorHarnessError);
create_exception!(_native, NotFoundError, FactorHarnessError);
create_exception!(_native, DataQualityError, FactorHarnessError);
create_exception!(_native, ExecutionError, FactorHarnessError);
create_exception!(_native, StorageError, FactorHarnessError);
create_exception!(_native, InternalError, FactorHarnessError);

#[pyfunction]
fn canonical_json(source: &str) -> PyResult<String> {
    let value: Value = serde_json::from_str(source).map_err(value_error)?;
    canonicalize(&value).map_err(value_error)
}

#[pyfunction]
fn content_hash_json(source: &str) -> PyResult<String> {
    let value: Value = serde_json::from_str(source).map_err(value_error)?;
    hash_canonical_json(&value)
        .map(|hash| hash.to_string())
        .map_err(value_error)
}

#[pyfunction]
fn new_object_id() -> String {
    ObjectId::new().to_string()
}

#[pyfunction]
fn inspect_schema(source: &str) -> PyResult<(String, String, String)> {
    let schema = SchemaDocument::parse_json(source).map_err(value_error)?;
    Ok((
        schema.id().to_string(),
        schema.version().to_string(),
        schema.fingerprint().to_string(),
    ))
}

#[pyfunction]
fn builtin_data_schemas() -> PyResult<String> {
    let schemas = builtin_descriptors()
        .map_err(value_error)?
        .into_iter()
        .map(|descriptor| {
            serde_json::json!({
                "dataset_ref": descriptor.dataset.resource_ref(),
                "schema_id": descriptor.schema_id,
                "schema_version": descriptor.schema_version,
                "fingerprint": descriptor.fingerprint,
                "ordering": descriptor.ordering,
                "fields": descriptor.schema.fields().iter().map(|field| {
                    serde_json::json!({
                        "name": field.name(),
                        "data_type": format!("{:?}", field.data_type()),
                        "nullable": field.is_nullable(),
                        "metadata": field.metadata(),
                    })
                }).collect::<Vec<_>>(),
            })
        })
        .collect::<Vec<_>>();
    serde_json::to_string(&schemas).map_err(value_error)
}

/// Small diagnostic JSON façade; bulk execution crosses the FFI boundary as Arrow.
#[pyfunction]
fn point_in_time_join(left: &str, right: &str) -> PyResult<String> {
    let left: Vec<DecisionRow<String, Value>> = serde_json::from_str(left).map_err(value_error)?;
    let right: Vec<VersionedRow<String, Value>> =
        serde_json::from_str(right).map_err(value_error)?;
    let joined = point_in_time_asof_join(&left, &right).map_err(value_error)?;
    serde_json::to_string(&joined).map_err(value_error)
}

fn information_store(events: &str, links: &str, signals: &str) -> PyResult<InformationEventStore> {
    let events: Vec<InformationEvent> = serde_json::from_str(events).map_err(value_error)?;
    let links: Vec<EventEntityLink> = serde_json::from_str(links).map_err(value_error)?;
    let signals: Vec<EventSignal> = serde_json::from_str(signals).map_err(value_error)?;
    InformationEventStore::new(events, links, signals).map_err(value_error)
}

/// Small diagnostic JSON façade; production ingestion and scans remain Arrow/Parquet based.
#[pyfunction]
fn information_query(events: &str, links: &str, signals: &str, request: &str) -> PyResult<String> {
    let request: EventQuery = serde_json::from_str(request).map_err(value_error)?;
    let visible = information_store(events, links, signals)?
        .query(&request)
        .map_err(value_error)?;
    serde_json::to_string(&visible).map_err(value_error)
}

/// Returns the Rust-owned canonical identity used by `InformationSummaryPlan`.
#[pyfunction]
fn information_store_hash(events: &str, links: &str, signals: &str) -> PyResult<String> {
    Ok(information_store(events, links, signals)?
        .content_hash()
        .to_string())
}

/// Returns event counts and dimensions without exposing raw text to an Agent.
#[pyfunction]
fn information_summarize(
    events: &str,
    links: &str,
    signals: &str,
    request: &str,
) -> PyResult<String> {
    let request: EventQuery = serde_json::from_str(request).map_err(value_error)?;
    let summary = information_store(events, links, signals)?
        .summarize(&request)
        .map_err(value_error)?;
    serde_json::to_string(&summary).map_err(value_error)
}

/// Materializes PIT-safe, decision-grid event features with Rust-owned semantics.
#[pyfunction]
fn information_materialize(
    events: &str,
    links: &str,
    signals: &str,
    plan: &str,
    points: &str,
) -> PyResult<String> {
    let plan: EventFeaturePlan = serde_json::from_str(plan).map_err(value_error)?;
    let points: Vec<EventDecisionPoint> = serde_json::from_str(points).map_err(value_error)?;
    let features = information_store(events, links, signals)?
        .materialize(&plan, &points)
        .map_err(value_error)?;
    serde_json::to_string(&features).map_err(value_error)
}

#[pyfunction]
fn compile_factor_spec(source: &str) -> PyResult<String> {
    let plan = FactorCompiler::builtins()
        .and_then(|compiler| compiler.compile_json(source))
        .map_err(value_error)?;
    serde_json::to_string(&plan).map_err(value_error)
}

#[pyfunction]
fn validate_label_spec(source: &str) -> PyResult<String> {
    let spec = LabelSpec::parse_json(source).map_err(value_error)?;
    let content_hash = spec.content_hash().map_err(value_error)?;
    serde_json::to_string(&serde_json::json!({
        "spec": spec,
        "content_hash": content_hash,
    }))
    .map_err(value_error)
}

#[pyfunction]
fn compute_labels(spec: &str, observations: &str) -> PyResult<String> {
    let spec = LabelSpec::parse_json(spec).map_err(value_error)?;
    let observations: Vec<PriceObservation> =
        serde_json::from_str(observations).map_err(value_error)?;
    let values = LabelEngine
        .compute(&spec, &observations)
        .map_err(value_error)?;
    serde_json::to_string(&values).map_err(value_error)
}

#[pyfunction]
fn validate_split_plan(source: &str) -> PyResult<String> {
    let plan = SplitPlan::parse_json(source).map_err(value_error)?;
    let content_hash = plan.content_hash().map_err(value_error)?;
    serde_json::to_string(&serde_json::json!({
        "plan": plan,
        "content_hash": content_hash,
    }))
    .map_err(value_error)
}

#[pyfunction]
fn validate_evaluation_plan(source: &str) -> PyResult<String> {
    let plan = EvaluationPlan::parse_json(source).map_err(value_error)?;
    let content_hash = plan.content_hash().map_err(value_error)?;
    serde_json::to_string(&serde_json::json!({
        "plan": plan,
        "content_hash": content_hash,
    }))
    .map_err(value_error)
}

#[pyfunction]
fn mining_optimize(factor_spec: &str, search_plan: &str) -> PyResult<String> {
    let factor_spec = fh_ir::FactorSpec::parse_json(factor_spec).map_err(value_error)?;
    let search_plan: SearchPlan = serde_json::from_str(search_plan).map_err(value_error)?;
    let batch = ParameterOptimizer
        .propose(&factor_spec, &search_plan)
        .map_err(value_error)?;
    serde_json::to_string(&batch).map_err(value_error)
}

#[pyfunction]
fn mining_mutate(factor_spec: &str, mutation_plan: &str) -> PyResult<String> {
    let factor_spec = fh_ir::FactorSpec::parse_json(factor_spec).map_err(value_error)?;
    let mutation_plan: MutationPlan = serde_json::from_str(mutation_plan).map_err(value_error)?;
    let batch = TypedGrammarMutator::builtins()
        .and_then(|mutator| mutator.mutate(&factor_spec, &mutation_plan))
        .map_err(value_error)?;
    serde_json::to_string(&batch).map_err(value_error)
}

#[pyfunction]
fn mining_analyze_novelty(series: &str, threshold: f64) -> PyResult<String> {
    let series: Vec<FactorSeries> = serde_json::from_str(series).map_err(value_error)?;
    let report = NoveltyAnalyzer
        .analyze(&series, threshold)
        .map_err(value_error)?;
    serde_json::to_string(&report).map_err(value_error)
}

#[pyfunction]
fn mining_residualize(
    series: &str,
    target: &str,
    controls: &str,
    ridge_lambda: f64,
) -> PyResult<String> {
    let series: Vec<FactorSeries> = serde_json::from_str(series).map_err(value_error)?;
    let target = ContentHash::from_str(target).map_err(value_error)?;
    let controls: Vec<ContentHash> = serde_json::from_str(controls).map_err(value_error)?;
    let residual = NoveltyAnalyzer
        .residualize(&series, target, &controls, ridge_lambda)
        .map_err(value_error)?;
    serde_json::to_string(&residual).map_err(value_error)
}

#[pyfunction]
fn mining_fit_model(request: &str) -> PyResult<String> {
    let request: ModelFitRequest = serde_json::from_str(request).map_err(value_error)?;
    let artifact = ModelFitter.fit(&request).map_err(value_error)?;
    serde_json::to_string(&artifact).map_err(value_error)
}

#[pyfunction]
fn mining_fit_walk_forward(request: &str, folds: &str) -> PyResult<String> {
    let request: ModelFitRequest = serde_json::from_str(request).map_err(value_error)?;
    let folds: Vec<WalkForwardFold> = serde_json::from_str(folds).map_err(value_error)?;
    let result = ModelFitter
        .fit_walk_forward(&request, &folds)
        .map_err(value_error)?;
    serde_json::to_string(&result).map_err(value_error)
}

fn experiment_store(database_path: &str, workspace: &str) -> PyResult<SqliteExperimentStore> {
    SqliteExperimentStore::open(database_path, workspace).map_err(experiment_error)
}

#[pyfunction]
fn experiment_register_data_snapshot(
    database_path: &str,
    workspace: &str,
    request: &str,
) -> PyResult<String> {
    let request: RegisterDataSnapshot = serde_json::from_str(request).map_err(value_error)?;
    let snapshot = experiment_store(database_path, workspace)?
        .register_data_snapshot(&request)
        .map_err(experiment_error)?;
    serde_json::to_string(&snapshot).map_err(value_error)
}

#[pyfunction]
fn experiment_register_data_snapshot_set(
    database_path: &str,
    workspace: &str,
    request: &str,
) -> PyResult<String> {
    let request: RegisterDataSnapshotSet = serde_json::from_str(request).map_err(value_error)?;
    let snapshot = experiment_store(database_path, workspace)?
        .register_data_snapshot_set(&request)
        .map_err(experiment_error)?;
    serde_json::to_string(&snapshot).map_err(value_error)
}

#[pyfunction]
fn experiment_get_data_snapshot(
    database_path: &str,
    workspace: &str,
    snapshot_id: &str,
) -> PyResult<String> {
    let snapshot_id = ObjectId::from_str(snapshot_id).map_err(value_error)?;
    let snapshot = experiment_store(database_path, workspace)?
        .get_data_snapshot(snapshot_id)
        .map_err(experiment_error)?;
    serde_json::to_string(&snapshot).map_err(value_error)
}

#[pyfunction]
fn experiment_get_data_snapshot_set(
    database_path: &str,
    workspace: &str,
    snapshot_set_id: &str,
) -> PyResult<String> {
    let snapshot_set_id = ObjectId::from_str(snapshot_set_id).map_err(value_error)?;
    let snapshot = experiment_store(database_path, workspace)?
        .get_data_snapshot_set(snapshot_set_id)
        .map_err(experiment_error)?;
    serde_json::to_string(&snapshot).map_err(value_error)
}

/// Test/research convenience that still routes fixture generation and verification through Rust.
#[pyfunction]
fn experiment_materialize_golden_snapshots(
    database_path: &str,
    workspace: &str,
    source_dir: &str,
) -> PyResult<String> {
    let store = experiment_store(database_path, workspace)?;
    let materialized = materialize_golden_fixtures(
        std::path::Path::new(source_dir),
        std::path::Path::new(workspace),
    )
    .map_err(value_error)?;
    let mut registered = Vec::new();
    let mut members = Vec::new();
    for dataset in &materialized.datasets {
        let manifest = load_manifest(&dataset.manifest_path).map_err(value_error)?;
        let snapshot = store
            .register_data_snapshot(&RegisterDataSnapshot {
                manifest: manifest.clone(),
                actor: "python-golden-fixture".to_owned(),
                trace_id: "python-golden-fixture".to_owned(),
                idempotency_key: format!("golden-snapshot:{}", manifest.snapshot_id),
            })
            .map_err(experiment_error)?;
        members.push(DataSnapshotSetMember {
            dataset_ref: manifest.dataset_ref,
            snapshot_id: manifest.snapshot_id,
            manifest_hash: manifest
                .manifest_hash
                .ok_or_else(|| value_error("golden manifest is not sealed"))?,
        });
        registered.push(snapshot);
    }
    let manifest = DataSnapshotSetManifest::new(ObjectId::new(), members).map_err(value_error)?;
    let snapshot_set = store
        .register_data_snapshot_set(&RegisterDataSnapshotSet {
            idempotency_key: format!("golden-snapshot-set:{}", manifest.snapshot_id),
            manifest,
            actor: "python-golden-fixture".to_owned(),
            trace_id: "python-golden-fixture".to_owned(),
        })
        .map_err(experiment_error)?;
    serde_json::to_string(&serde_json::json!({
        "snapshot_set": snapshot_set,
        "members": registered,
    }))
    .map_err(value_error)
}

#[pyfunction]
fn experiment_create_run(database_path: &str, workspace: &str, request: &str) -> PyResult<String> {
    let request: CreateRun = serde_json::from_str(request).map_err(value_error)?;
    let run = experiment_store(database_path, workspace)?
        .create_run(&request)
        .map_err(experiment_error)?;
    serde_json::to_string(&run).map_err(value_error)
}

#[pyfunction]
fn experiment_create_candidate(
    database_path: &str,
    workspace: &str,
    request: &str,
) -> PyResult<String> {
    let request: CreateCandidate = serde_json::from_str(request).map_err(value_error)?;
    let candidate = experiment_store(database_path, workspace)?
        .create_candidate(&request)
        .map_err(experiment_error)?;
    serde_json::to_string(&candidate).map_err(value_error)
}

#[pyfunction]
fn experiment_screen(
    database_path: &str,
    workspace: &str,
    grant: &str,
    request: &str,
) -> PyResult<String> {
    let grant: AccessGrant = serde_json::from_str(grant).map_err(value_error)?;
    let request: CreateExperiment = serde_json::from_str(request).map_err(value_error)?;
    let experiment = experiment_store(database_path, workspace)?
        .create_experiment(&grant, &request)
        .map_err(experiment_error)?;
    serde_json::to_string(&experiment).map_err(value_error)
}

#[pyfunction]
fn experiment_begin_attempt(
    database_path: &str,
    workspace: &str,
    request: &str,
) -> PyResult<String> {
    let request: BeginAttempt = serde_json::from_str(request).map_err(value_error)?;
    let attempt = experiment_store(database_path, workspace)?
        .begin_attempt(&request)
        .map_err(experiment_error)?;
    serde_json::to_string(&attempt).map_err(value_error)
}

#[pyfunction]
fn experiment_commit(database_path: &str, workspace: &str, request: &str) -> PyResult<String> {
    let request: CommitResult = serde_json::from_str(request).map_err(value_error)?;
    let experiment = experiment_store(database_path, workspace)?
        .commit_result(&request)
        .map_err(experiment_error)?;
    serde_json::to_string(&experiment).map_err(value_error)
}

#[pyfunction]
fn experiment_status(database_path: &str, workspace: &str, id: &str) -> PyResult<String> {
    let id = ObjectId::from_str(id).map_err(value_error)?;
    let experiment = experiment_store(database_path, workspace)?
        .get_experiment(id)
        .map_err(experiment_error)?;
    serde_json::to_string(&experiment).map_err(value_error)
}

#[pyfunction]
fn experiment_cancel(database_path: &str, workspace: &str, request: &str) -> PyResult<String> {
    let request: CancelExperiment = serde_json::from_str(request).map_err(value_error)?;
    let experiment = experiment_store(database_path, workspace)?
        .cancel_experiment(&request)
        .map_err(experiment_error)?;
    serde_json::to_string(&experiment).map_err(value_error)
}

#[pyfunction]
fn experiment_decide(database_path: &str, workspace: &str, request: &str) -> PyResult<String> {
    let request: Decision = serde_json::from_str(request).map_err(value_error)?;
    let decision = experiment_store(database_path, workspace)?
        .append_decision(&request)
        .map_err(experiment_error)?;
    serde_json::to_string(&decision).map_err(value_error)
}

#[pyfunction]
fn experiment_factor_version(
    database_path: &str,
    workspace: &str,
    factor_version_id: &str,
) -> PyResult<String> {
    let factor_version_id = ObjectId::from_str(factor_version_id).map_err(value_error)?;
    let version = experiment_store(database_path, workspace)?
        .get_factor_version(factor_version_id)
        .map_err(experiment_error)?;
    serde_json::to_string(&version).map_err(value_error)
}

#[pyfunction]
fn experiment_factor_versions_for_run(
    database_path: &str,
    workspace: &str,
    run_id: &str,
) -> PyResult<String> {
    let run_id = ObjectId::from_str(run_id).map_err(value_error)?;
    let versions = experiment_store(database_path, workspace)?
        .factor_versions_for_run(run_id)
        .map_err(experiment_error)?;
    serde_json::to_string(&versions).map_err(value_error)
}

#[pyfunction]
fn experiment_transition_factor_version(
    database_path: &str,
    workspace: &str,
    request: &str,
) -> PyResult<String> {
    let request: TransitionFactorVersion = serde_json::from_str(request).map_err(value_error)?;
    let version = experiment_store(database_path, workspace)?
        .transition_factor_version(&request)
        .map_err(experiment_error)?;
    serde_json::to_string(&version).map_err(value_error)
}

#[pyfunction]
fn experiment_report(database_path: &str, workspace: &str, id: &str) -> PyResult<String> {
    let id = ObjectId::from_str(id).map_err(value_error)?;
    let store = experiment_store(database_path, workspace)?;
    let experiment = store.get_experiment(id).map_err(experiment_error)?;
    let evidence = experiment
        .evidence_id
        .map(|evidence_id| store.get_evidence(evidence_id))
        .transpose()
        .map_err(experiment_error)?;
    let budget = store
        .budget_state(experiment.descriptor.run_id)
        .map_err(experiment_error)?;
    serde_json::to_string(&serde_json::json!({
        "experiment": experiment,
        "evidence": evidence,
        "budget": budget,
    }))
    .map_err(value_error)
}

/// Stateful, run-scoped Agent gateway. Restarting Python reissues a fresh capability token.
#[pyclass]
#[derive(Debug)]
struct AgentToolGateway {
    gateway: ToolGateway,
    token: fh_policy::CapabilityToken,
}

#[pymethods]
impl AgentToolGateway {
    #[new]
    #[allow(clippy::too_many_arguments)]
    fn new(
        database_path: &str,
        workspace: &str,
        memory_path: &str,
        run_id: &str,
        policy_config: &str,
        screen_plans: &str,
        capabilities: &str,
        executor_mode: Option<&str>,
        novelty_plans: Option<&str>,
        model_plans: Option<&str>,
        hft_replay_plans: Option<&str>,
        hft_simulation_plans: Option<&str>,
        information_summary_sources: Option<&str>,
    ) -> PyResult<Self> {
        let run_id = ObjectId::from_str(run_id).map_err(value_error)?;
        let policy_config: PolicyConfig =
            serde_json::from_str(policy_config).map_err(value_error)?;
        let screen_plans: Vec<ScreenPlan> =
            serde_json::from_str(screen_plans).map_err(value_error)?;
        let capabilities: std::collections::BTreeSet<Capability> =
            serde_json::from_str(capabilities).map_err(value_error)?;
        let policy = PolicyEngine::new(policy_config);
        let token = policy.mint(run_id, &capabilities).map_err(value_error)?;
        let store =
            SqliteExperimentStore::open(database_path, workspace).map_err(experiment_error)?;
        let memory = fh_agent_api::ResearchMemory::open(memory_path).map_err(value_error)?;
        let novelty_plans: Vec<NoveltyPlan> =
            serde_json::from_str(novelty_plans.unwrap_or("[]")).map_err(value_error)?;
        let model_plans: Vec<ModelPlan> =
            serde_json::from_str(model_plans.unwrap_or("[]")).map_err(value_error)?;
        let hft_replay_plans: Vec<HftReplayPlan> =
            serde_json::from_str(hft_replay_plans.unwrap_or("[]")).map_err(value_error)?;
        let hft_simulation_plans: Vec<HftSimulationPlan> =
            serde_json::from_str(hft_simulation_plans.unwrap_or("[]")).map_err(value_error)?;
        let information_summary_sources: Vec<InformationSummarySource> =
            serde_json::from_str(information_summary_sources.unwrap_or("[]"))
                .map_err(value_error)?;
        let mut gateway =
            ToolGateway::new(store, policy, memory, screen_plans).map_err(gateway_error)?;
        for plan in novelty_plans {
            gateway = gateway.with_novelty_plan(plan).map_err(gateway_error)?;
        }
        for plan in model_plans {
            gateway = gateway.with_model_plan(plan).map_err(gateway_error)?;
        }
        for plan in hft_replay_plans {
            gateway = gateway.with_hft_replay_plan(plan).map_err(gateway_error)?;
        }
        for plan in hft_simulation_plans {
            gateway = gateway
                .with_hft_simulation_plan(plan)
                .map_err(gateway_error)?;
        }
        for source in information_summary_sources {
            gateway = gateway
                .with_information_summary_source(source)
                .map_err(gateway_error)?;
        }
        let gateway = match executor_mode.unwrap_or("async") {
            "async" => gateway,
            "conformance" => gateway.with_conformance_executor(workspace),
            other => return Err(value_error(format!("unknown executor mode '{other}'"))),
        };
        Ok(Self { gateway, token })
    }

    fn call(&self, tool: &str, request: &str) -> PyResult<String> {
        let response = self
            .gateway
            .call(tool, &self.token, request)
            .map_err(gateway_error)?;
        serde_json::to_string(&response).map_err(value_error)
    }
}

fn value_error(error: impl std::fmt::Display) -> PyErr {
    python_error(
        ErrorEnvelope::new(
            ErrorCode::ValidationFailed,
            ErrorCategory::Validation,
            error.to_string(),
            false,
        )
        .with_details(serde_json::json!({
            "impact": "the request was rejected before a new fact was committed",
            "next_step": "correct the typed input using the diagnostic and retry",
        })),
    )
}

fn experiment_error(error: fh_experiment::ExperimentError) -> PyErr {
    let envelope = error.envelope();
    drop(error);
    python_error(envelope)
}

fn gateway_error(error: fh_agent_api::GatewayError) -> PyErr {
    let envelope = error.envelope();
    drop(error);
    python_error(envelope)
}

fn python_error(envelope: ErrorEnvelope) -> PyErr {
    let ErrorEnvelope {
        code,
        category,
        message,
        retryable,
        trace_id,
        details,
    } = envelope;
    let error = match category {
        ErrorCategory::Validation => ValidationError::new_err(message.clone()),
        ErrorCategory::Authorization => AuthorizationError::new_err(message.clone()),
        ErrorCategory::Budget => BudgetExceededError::new_err(message.clone()),
        ErrorCategory::Conflict => ConflictError::new_err(message.clone()),
        ErrorCategory::NotFound => NotFoundError::new_err(message.clone()),
        ErrorCategory::DataQuality => DataQualityError::new_err(message.clone()),
        ErrorCategory::Execution => ExecutionError::new_err(message.clone()),
        ErrorCategory::Storage => StorageError::new_err(message.clone()),
        ErrorCategory::Internal => InternalError::new_err(message.clone()),
    };
    Python::attach(|python| {
        let value = error.value(python);
        let code_name = serde_json::to_value(code)
            .ok()
            .and_then(|value| value.as_str().map(str::to_owned))
            .unwrap_or_else(|| "INTERNAL_INVARIANT_VIOLATION".to_owned());
        let category_name = serde_json::to_value(category)
            .ok()
            .and_then(|value| value.as_str().map(str::to_owned))
            .unwrap_or_else(|| "internal".to_owned());
        let details_json = serde_json::to_string(&details).unwrap_or_else(|_| "{}".into());
        let envelope_json = serde_json::to_string(&ErrorEnvelope {
            code,
            category,
            message,
            retryable,
            trace_id,
            details,
        })
        .unwrap_or_else(|_| "{}".into());
        let _ = value.setattr("code", code_name);
        let _ = value.setattr("category", category_name);
        let _ = value.setattr("retryable", retryable);
        let _ = value.setattr("trace_id", trace_id.to_string());
        let _ = value.setattr("details_json", details_json);
        let _ = value.setattr("envelope_json", envelope_json);
    });
    error
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add(
        "FactorHarnessError",
        module.py().get_type::<FactorHarnessError>(),
    )?;
    module.add("ValidationError", module.py().get_type::<ValidationError>())?;
    module.add(
        "AuthorizationError",
        module.py().get_type::<AuthorizationError>(),
    )?;
    module.add(
        "BudgetExceededError",
        module.py().get_type::<BudgetExceededError>(),
    )?;
    module.add("ConflictError", module.py().get_type::<ConflictError>())?;
    module.add("NotFoundError", module.py().get_type::<NotFoundError>())?;
    module.add(
        "DataQualityError",
        module.py().get_type::<DataQualityError>(),
    )?;
    module.add("ExecutionError", module.py().get_type::<ExecutionError>())?;
    module.add("StorageError", module.py().get_type::<StorageError>())?;
    module.add("InternalError", module.py().get_type::<InternalError>())?;
    module.add_function(wrap_pyfunction!(canonical_json, module)?)?;
    module.add_function(wrap_pyfunction!(content_hash_json, module)?)?;
    module.add_function(wrap_pyfunction!(new_object_id, module)?)?;
    module.add_function(wrap_pyfunction!(inspect_schema, module)?)?;
    module.add_function(wrap_pyfunction!(builtin_data_schemas, module)?)?;
    module.add_function(wrap_pyfunction!(point_in_time_join, module)?)?;
    module.add_function(wrap_pyfunction!(information_query, module)?)?;
    module.add_function(wrap_pyfunction!(information_store_hash, module)?)?;
    module.add_function(wrap_pyfunction!(information_summarize, module)?)?;
    module.add_function(wrap_pyfunction!(information_materialize, module)?)?;
    module.add_function(wrap_pyfunction!(compile_factor_spec, module)?)?;
    module.add_function(wrap_pyfunction!(validate_label_spec, module)?)?;
    module.add_function(wrap_pyfunction!(compute_labels, module)?)?;
    module.add_function(wrap_pyfunction!(validate_split_plan, module)?)?;
    module.add_function(wrap_pyfunction!(validate_evaluation_plan, module)?)?;
    module.add_function(wrap_pyfunction!(mining_optimize, module)?)?;
    module.add_function(wrap_pyfunction!(mining_mutate, module)?)?;
    module.add_function(wrap_pyfunction!(mining_analyze_novelty, module)?)?;
    module.add_function(wrap_pyfunction!(mining_residualize, module)?)?;
    module.add_function(wrap_pyfunction!(mining_fit_model, module)?)?;
    module.add_function(wrap_pyfunction!(mining_fit_walk_forward, module)?)?;
    module.add_function(wrap_pyfunction!(experiment_register_data_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(
        experiment_register_data_snapshot_set,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(experiment_get_data_snapshot, module)?)?;
    module.add_function(wrap_pyfunction!(experiment_get_data_snapshot_set, module)?)?;
    module.add_function(wrap_pyfunction!(
        experiment_materialize_golden_snapshots,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(experiment_create_run, module)?)?;
    module.add_function(wrap_pyfunction!(experiment_create_candidate, module)?)?;
    module.add_function(wrap_pyfunction!(experiment_screen, module)?)?;
    module.add_function(wrap_pyfunction!(experiment_begin_attempt, module)?)?;
    module.add_function(wrap_pyfunction!(experiment_commit, module)?)?;
    module.add_function(wrap_pyfunction!(experiment_status, module)?)?;
    module.add_function(wrap_pyfunction!(experiment_cancel, module)?)?;
    module.add_function(wrap_pyfunction!(experiment_decide, module)?)?;
    module.add_function(wrap_pyfunction!(experiment_factor_version, module)?)?;
    module.add_function(wrap_pyfunction!(
        experiment_factor_versions_for_run,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(
        experiment_transition_factor_version,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(experiment_report, module)?)?;
    module.add_class::<AgentToolGateway>()?;
    Ok(())
}
