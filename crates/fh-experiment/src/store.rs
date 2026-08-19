use std::{
    collections::BTreeSet,
    fs,
    path::PathBuf,
    str::FromStr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use fh_data::{DataSnapshotManifest, DatasetCatalog, SnapshotState, validate_manifest};
use fh_eval::{EvaluationView, EvidenceBundle};
use fh_types::{ContentHash, ObjectId, TimestampNs, hash_canonical_json};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde::Serialize;

use crate::{
    AccessGrant, AccessLimits, AdvanceMiningStudy, AttemptState, AuditEvent, BeginAttempt,
    BudgetAmounts, BudgetState, CancelExperiment, Candidate, CandidateState, Capability,
    CommitResult, Confidence, CreateCandidate, CreateExperiment, CreateMiningStudy, CreateRun,
    DataSnapshotSetManifest, DataSnapshotSetMember, Decision, DecisionAction, EvidenceRecord,
    Experiment, ExperimentAttempt, ExperimentDescriptor, ExperimentError, ExperimentState,
    FactorVersion, FactorVersionEvidenceLineage, FactorVersionPromotion, FactorVersionState,
    FailAttempt, LinkMiningCandidate, LinkMiningExperiment, MiningStudy, MiningStudyState,
    MiningTrial, MiningTrialState, ModelCandidate, ModelComponentLineage, PromotionAuthorization,
    RegisterDataSnapshot, RegisterDataSnapshotSet, RegisterModelCandidate, RegisteredDataSnapshot,
    RegisteredDataSnapshotSet, ResearchRun, ResearchRunState, RunBudget, TransitionFactorVersion,
    TransitionRun,
};

const PROMOTION_POLICY_VERSION: &str = "promotion-pareto@1";

const DATABASE_SCHEMA: &str = r"
CREATE TABLE IF NOT EXISTS data_snapshots (
    id TEXT PRIMARY KEY,
    manifest_hash TEXT NOT NULL UNIQUE,
    manifest_json TEXT NOT NULL,
    state TEXT NOT NULL,
    health_reason TEXT,
    registered_at_ns INTEGER NOT NULL,
    updated_at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS data_snapshot_sets (
    id TEXT PRIMARY KEY,
    manifest_hash TEXT NOT NULL UNIQUE,
    manifest_json TEXT NOT NULL,
    state TEXT NOT NULL,
    health_reason TEXT,
    registered_at_ns INTEGER NOT NULL,
    updated_at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS data_snapshot_set_members (
    snapshot_set_id TEXT NOT NULL REFERENCES data_snapshot_sets(id),
    dataset_ref TEXT NOT NULL,
    snapshot_id TEXT NOT NULL REFERENCES data_snapshots(id),
    manifest_hash TEXT NOT NULL,
    PRIMARY KEY(snapshot_set_id, dataset_ref),
    UNIQUE(snapshot_set_id, snapshot_id)
);
CREATE TABLE IF NOT EXISTS research_runs (
    id TEXT PRIMARY KEY,
    objective_hash TEXT NOT NULL,
    policy_hash TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    state TEXT NOT NULL,
    created_at_ns INTEGER NOT NULL,
    updated_at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS budgets (
    run_id TEXT PRIMARY KEY REFERENCES research_runs(id),
    total_experiments INTEGER NOT NULL,
    total_candidates INTEGER NOT NULL,
    total_scan_bytes INTEGER NOT NULL,
    total_cpu_seconds INTEGER NOT NULL,
    total_wall_seconds INTEGER NOT NULL,
    reserved_experiments INTEGER NOT NULL DEFAULT 0,
    reserved_scan_bytes INTEGER NOT NULL DEFAULT 0,
    reserved_cpu_seconds INTEGER NOT NULL DEFAULT 0,
    consumed_experiments INTEGER NOT NULL DEFAULT 0,
    consumed_candidates INTEGER NOT NULL DEFAULT 0,
    consumed_scan_bytes INTEGER NOT NULL DEFAULT 0,
    consumed_cpu_seconds INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS candidates (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES research_runs(id),
    factor_spec_hash TEXT NOT NULL,
    family_fingerprint TEXT NOT NULL,
    plan_hash TEXT NOT NULL,
    state TEXT NOT NULL,
    created_at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS mining_studies (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES research_runs(id),
    plan_hash TEXT NOT NULL,
    family_fingerprint TEXT NOT NULL,
    search_plan_json TEXT NOT NULL,
    objective_metric_id TEXT NOT NULL,
    state TEXT NOT NULL,
    current_rung INTEGER NOT NULL,
    created_at_ns INTEGER NOT NULL,
    updated_at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS mining_trials (
    study_id TEXT NOT NULL REFERENCES mining_studies(id),
    trial_id TEXT NOT NULL,
    factor_spec_hash TEXT NOT NULL,
    rung INTEGER NOT NULL,
    resource INTEGER NOT NULL,
    trial_json TEXT NOT NULL,
    state TEXT NOT NULL,
    candidate_id TEXT REFERENCES candidates(id),
    experiment_id TEXT REFERENCES experiments(id),
    evidence_id TEXT REFERENCES evidence(id),
    objective_value REAL,
    failure_code TEXT,
    created_at_ns INTEGER NOT NULL,
    updated_at_ns INTEGER NOT NULL,
    PRIMARY KEY(study_id, trial_id),
    UNIQUE(study_id, rung, factor_spec_hash, resource)
);
CREATE TABLE IF NOT EXISTS model_candidates (
    candidate_id TEXT PRIMARY KEY REFERENCES candidates(id),
    study_id TEXT NOT NULL REFERENCES mining_studies(id),
    model_hash TEXT NOT NULL UNIQUE,
    model_json TEXT NOT NULL,
    components_json TEXT NOT NULL,
    created_at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS experiments (
    id TEXT PRIMARY KEY,
    experiment_key TEXT NOT NULL UNIQUE,
    run_id TEXT NOT NULL REFERENCES research_runs(id),
    candidate_id TEXT NOT NULL REFERENCES candidates(id),
    snapshot_id TEXT NOT NULL,
    view TEXT NOT NULL,
    descriptor_json TEXT NOT NULL,
    state TEXT NOT NULL,
    reserved_experiments INTEGER NOT NULL,
    reserved_scan_bytes INTEGER NOT NULL,
    reserved_cpu_seconds INTEGER NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    evidence_id TEXT,
    artifact_manifest_hash TEXT,
    trace_id TEXT NOT NULL,
    created_at_ns INTEGER NOT NULL,
    started_at_ns INTEGER,
    finished_at_ns INTEGER
);
CREATE TABLE IF NOT EXISTS attempts (
    id TEXT PRIMARY KEY,
    experiment_id TEXT NOT NULL REFERENCES experiments(id),
    ordinal INTEGER NOT NULL,
    state TEXT NOT NULL,
    failure_code TEXT,
    started_at_ns INTEGER NOT NULL,
    finished_at_ns INTEGER,
    UNIQUE(experiment_id, ordinal)
);
CREATE TABLE IF NOT EXISTS evidence (
    id TEXT PRIMARY KEY,
    experiment_id TEXT NOT NULL UNIQUE REFERENCES experiments(id),
    run_id TEXT NOT NULL REFERENCES research_runs(id),
    candidate_id TEXT NOT NULL REFERENCES candidates(id),
    view TEXT NOT NULL,
    bundle_json TEXT NOT NULL,
    evidence_hash TEXT NOT NULL,
    healthy INTEGER NOT NULL,
    health_reason TEXT,
    created_at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS decisions (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES research_runs(id),
    candidate_id TEXT NOT NULL REFERENCES candidates(id),
    action TEXT NOT NULL,
    reasoning_summary TEXT NOT NULL,
    next_hypothesis_delta TEXT,
    confidence TEXT NOT NULL,
    actor TEXT NOT NULL,
    trace_id TEXT NOT NULL,
    created_at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS decision_evidence (
    decision_id TEXT NOT NULL REFERENCES decisions(id),
    evidence_id TEXT NOT NULL REFERENCES evidence(id),
    PRIMARY KEY(decision_id, evidence_id)
);
CREATE TABLE IF NOT EXISTS factor_versions (
    id TEXT PRIMARY KEY,
    version_hash TEXT NOT NULL UNIQUE,
    factor_spec_hash TEXT NOT NULL,
    plan_hash TEXT NOT NULL,
    state TEXT NOT NULL,
    healthy INTEGER NOT NULL,
    health_reason TEXT,
    created_at_ns INTEGER NOT NULL,
    updated_at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS factor_version_promotions (
    candidate_id TEXT PRIMARY KEY REFERENCES candidates(id),
    factor_version_id TEXT NOT NULL REFERENCES factor_versions(id),
    run_id TEXT NOT NULL REFERENCES research_runs(id),
    decision_id TEXT NOT NULL UNIQUE REFERENCES decisions(id),
    snapshot_id TEXT NOT NULL,
    evidence_lineage_json TEXT NOT NULL,
    created_at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS split_access (
    run_id TEXT NOT NULL REFERENCES research_runs(id),
    view TEXT NOT NULL,
    scope_kind TEXT NOT NULL,
    scope_key TEXT NOT NULL,
    access_count INTEGER NOT NULL,
    PRIMARY KEY(run_id, view, scope_kind, scope_key)
);
CREATE TABLE IF NOT EXISTS idempotency (
    operation TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    object_type TEXT NOT NULL,
    object_id TEXT NOT NULL,
    created_at_ns INTEGER NOT NULL,
    PRIMARY KEY(operation, idempotency_key)
);
CREATE TABLE IF NOT EXISTS audit_events (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    object_type TEXT NOT NULL,
    object_id TEXT NOT NULL,
    reason TEXT,
    occurred_at_ns INTEGER NOT NULL,
    trace_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS snapshot_impacts (
    snapshot_id TEXT NOT NULL,
    evidence_id TEXT NOT NULL REFERENCES evidence(id),
    reason TEXT NOT NULL,
    occurred_at_ns INTEGER NOT NULL,
    PRIMARY KEY(snapshot_id, evidence_id)
);
CREATE INDEX IF NOT EXISTS idx_experiments_run ON experiments(run_id, created_at_ns);
CREATE INDEX IF NOT EXISTS idx_mining_studies_run ON mining_studies(run_id, created_at_ns);
CREATE INDEX IF NOT EXISTS idx_mining_trials_state ON mining_trials(study_id, rung, state);
CREATE INDEX IF NOT EXISTS idx_evidence_snapshot ON experiments(snapshot_id, evidence_id);
CREATE INDEX IF NOT EXISTS idx_audit_object ON audit_events(object_type, object_id, sequence);
CREATE INDEX IF NOT EXISTS idx_factor_promotions_run
    ON factor_version_promotions(run_id, created_at_ns);
CREATE INDEX IF NOT EXISTS idx_factor_promotions_snapshot
    ON factor_version_promotions(snapshot_id, created_at_ns);
";

/// `SQLite` WAL-backed source of truth for M3 research state.
#[derive(Clone, Debug)]
pub struct SqliteExperimentStore {
    database_path: PathBuf,
    artifact_workspace: PathBuf,
}

impl SqliteExperimentStore {
    /// Opens or creates a store and applies the idempotent v1 schema.
    ///
    /// # Errors
    ///
    /// Returns an error when the database cannot be opened or initialized.
    pub fn open(
        database_path: impl Into<PathBuf>,
        artifact_workspace: impl Into<PathBuf>,
    ) -> Result<Self, ExperimentError> {
        let store = Self {
            database_path: database_path.into(),
            artifact_workspace: artifact_workspace.into(),
        };
        let connection = store.connection()?;
        connection.execute_batch(DATABASE_SCHEMA)?;
        migrate_budget_schema(&connection)?;
        Ok(store)
    }

    fn connection(&self) -> Result<Connection, ExperimentError> {
        let connection = Connection::open(&self.database_path)?;
        connection.busy_timeout(Duration::from_secs(10))?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "foreign_keys", "ON")?;
        connection.pragma_update(None, "synchronous", "FULL")?;
        Ok(connection)
    }

    /// Verifies and persists one sealed Data Snapshot before it can back a Research Run.
    ///
    /// Verification covers the typed built-in dataset contract, manifest self-hash, safe
    /// partition URIs, partition bytes/sizes, and Arrow schema fingerprints under the store
    /// workspace. Registration is idempotent and never trusts a caller-supplied sealed flag alone.
    ///
    /// # Errors
    ///
    /// Returns an error for an unsealed/incomplete manifest, data quality failure, identity
    /// conflict, I/O failure, or idempotency conflict.
    pub fn register_data_snapshot(
        &self,
        request: &RegisterDataSnapshot,
    ) -> Result<RegisteredDataSnapshot, ExperimentError> {
        if request.manifest.partitions.is_empty() || request.manifest.sealed_at.is_none() {
            return Err(ExperimentError::IncompleteSnapshotManifest);
        }
        let mut catalog = DatasetCatalog::with_builtins()?;
        catalog.register_snapshot(request.manifest.clone())?;
        let now = now_timestamp()?;
        let quality = validate_manifest(&request.manifest, &self.artifact_workspace, now)?;
        if quality.blocks_strict_seal() {
            return Err(ExperimentError::SnapshotQualityRejected {
                violations: u64::try_from(quality.violations.len()).map_err(|_| {
                    ExperimentError::IntegerOverflow {
                        field: "snapshot quality violations",
                    }
                })?,
            });
        }
        let manifest_hash = request
            .manifest
            .manifest_hash
            .ok_or(ExperimentError::IncompleteSnapshotManifest)?;
        let request_hash = hash_canonical_json(request)?;
        let manifest_json = serialize(&request.manifest)?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(id) = find_idempotent(
            &transaction,
            "register_data_snapshot",
            &request.idempotency_key,
            request_hash,
        )? {
            let snapshot = read_registered_snapshot(&transaction, id)?;
            transaction.commit()?;
            return Ok(snapshot);
        }
        let existing = transaction
            .query_row(
                "SELECT manifest_hash, manifest_json FROM data_snapshots WHERE id = ?1",
                [request.manifest.snapshot_id.to_string()],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()?;
        if let Some((stored_hash, stored_json)) = existing {
            if stored_hash != manifest_hash.to_string() || stored_json != manifest_json {
                return Err(ExperimentError::SnapshotIdentityConflict(
                    request.manifest.snapshot_id,
                ));
            }
        } else {
            transaction.execute(
                "INSERT INTO data_snapshots
                 (id, manifest_hash, manifest_json, state, health_reason,
                  registered_at_ns, updated_at_ns)
                 VALUES (?1, ?2, ?3, ?4, NULL, ?5, ?5)",
                params![
                    request.manifest.snapshot_id.to_string(),
                    manifest_hash.to_string(),
                    manifest_json,
                    snapshot_state_str(SnapshotState::Sealed),
                    now.unix_nanos()
                ],
            )?;
            append_audit(
                &transaction,
                &request.actor,
                "data_snapshot.registered",
                "data_snapshot",
                request.manifest.snapshot_id,
                Some(&manifest_hash.to_string()),
                &request.trace_id,
                now,
            )?;
        }
        save_idempotent(
            &transaction,
            "register_data_snapshot",
            &request.idempotency_key,
            request_hash,
            "data_snapshot",
            request.manifest.snapshot_id,
            now,
        )?;
        let snapshot = read_registered_snapshot(&transaction, request.manifest.snapshot_id)?;
        transaction.commit()?;
        Ok(snapshot)
    }

    /// Reads one registered Data Snapshot and its mutable health projection.
    ///
    /// # Errors
    ///
    /// Returns an error when the snapshot is missing or corrupt.
    pub fn get_data_snapshot(
        &self,
        id: ObjectId,
    ) -> Result<RegisteredDataSnapshot, ExperimentError> {
        read_registered_snapshot(&self.connection()?, id)
    }

    /// Registers an immutable, content-addressed set of verified dataset snapshots.
    ///
    /// A Research Run references this set ID, allowing a multi-input `FactorSpec` to retain one
    /// exact snapshot hash while every dataset member remains independently verifiable.
    ///
    /// # Errors
    ///
    /// Returns an error for an empty/unsorted set, missing or unhealthy members, hash mismatch,
    /// immutable identity conflict, or idempotency failure.
    pub fn register_data_snapshot_set(
        &self,
        request: &RegisterDataSnapshotSet,
    ) -> Result<RegisteredDataSnapshotSet, ExperimentError> {
        validate_snapshot_set_shape(&request.manifest)?;
        let expected_hash = snapshot_set_hash(&request.manifest)?;
        if request.manifest.manifest_hash != expected_hash {
            return Err(ExperimentError::SnapshotSetHashMismatch {
                expected: expected_hash,
                actual: request.manifest.manifest_hash,
            });
        }
        let request_hash = hash_canonical_json(request)?;
        let manifest_json = serialize(&request.manifest)?;
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(id) = find_idempotent(
            &transaction,
            "register_data_snapshot_set",
            &request.idempotency_key,
            request_hash,
        )? {
            let snapshot = read_registered_snapshot_set(&transaction, id)?;
            transaction.commit()?;
            return Ok(snapshot);
        }
        for member in &request.manifest.members {
            let snapshot = read_registered_snapshot(&transaction, member.snapshot_id)?;
            if snapshot.state != SnapshotState::Sealed
                || snapshot.manifest.dataset_ref != member.dataset_ref
                || snapshot.manifest.manifest_hash != Some(member.manifest_hash)
            {
                return Err(ExperimentError::SnapshotSetMemberMismatch(
                    member.dataset_ref.clone(),
                ));
            }
        }
        let existing = transaction
            .query_row(
                "SELECT manifest_hash, manifest_json FROM data_snapshot_sets WHERE id = ?1",
                [request.manifest.snapshot_id.to_string()],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()?;
        if let Some((stored_hash, stored_json)) = existing {
            if stored_hash != expected_hash.to_string() || stored_json != manifest_json {
                return Err(ExperimentError::SnapshotIdentityConflict(
                    request.manifest.snapshot_id,
                ));
            }
        } else {
            transaction.execute(
                "INSERT INTO data_snapshot_sets
                 (id, manifest_hash, manifest_json, state, health_reason,
                  registered_at_ns, updated_at_ns)
                 VALUES (?1, ?2, ?3, ?4, NULL, ?5, ?5)",
                params![
                    request.manifest.snapshot_id.to_string(),
                    expected_hash.to_string(),
                    manifest_json,
                    snapshot_state_str(SnapshotState::Sealed),
                    now.unix_nanos()
                ],
            )?;
            for member in &request.manifest.members {
                transaction.execute(
                    "INSERT INTO data_snapshot_set_members
                     (snapshot_set_id, dataset_ref, snapshot_id, manifest_hash)
                     VALUES (?1, ?2, ?3, ?4)",
                    params![
                        request.manifest.snapshot_id.to_string(),
                        member.dataset_ref,
                        member.snapshot_id.to_string(),
                        member.manifest_hash.to_string()
                    ],
                )?;
            }
            append_audit(
                &transaction,
                &request.actor,
                "data_snapshot_set.registered",
                "data_snapshot_set",
                request.manifest.snapshot_id,
                Some(&expected_hash.to_string()),
                &request.trace_id,
                now,
            )?;
        }
        save_idempotent(
            &transaction,
            "register_data_snapshot_set",
            &request.idempotency_key,
            request_hash,
            "data_snapshot_set",
            request.manifest.snapshot_id,
            now,
        )?;
        let snapshot = read_registered_snapshot_set(&transaction, request.manifest.snapshot_id)?;
        transaction.commit()?;
        Ok(snapshot)
    }

    /// Reads one registered Research Run snapshot set.
    ///
    /// # Errors
    ///
    /// Returns an error when the set is missing or corrupt.
    pub fn get_data_snapshot_set(
        &self,
        id: ObjectId,
    ) -> Result<RegisteredDataSnapshotSet, ExperimentError> {
        read_registered_snapshot_set(&self.connection()?, id)
    }

    /// Verifies that a sealed snapshot set contains every dataset required by a compiled plan.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid set or missing dataset member.
    pub fn validate_snapshot_inputs<'a>(
        &self,
        id: ObjectId,
        datasets: impl IntoIterator<Item = &'a String>,
    ) -> Result<(), ExperimentError> {
        let snapshot = self.get_data_snapshot_set(id)?;
        if snapshot.state != SnapshotState::Sealed {
            return Err(ExperimentError::SnapshotNotUsable(id));
        }
        let members = snapshot
            .manifest
            .members
            .iter()
            .map(|member| member.dataset_ref.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        for dataset in datasets {
            if !members.contains(dataset.as_str()) {
                return Err(ExperimentError::SnapshotDatasetMissing(dataset.clone()));
            }
        }
        Ok(())
    }

    /// Creates a runnable run with its budget and audit event atomically.
    ///
    /// # Errors
    ///
    /// Returns an error for database, identity, integer, or idempotency failures.
    pub fn create_run(&self, request: &CreateRun) -> Result<ResearchRun, ExperimentError> {
        let request_hash = hash_canonical_json(request)?;
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(id) = find_idempotent(
            &transaction,
            "create_run",
            &request.idempotency_key,
            request_hash,
        )? {
            let run = read_run(&transaction, id)?;
            transaction.commit()?;
            return Ok(run);
        }
        let snapshot = read_registered_snapshot_set(&transaction, request.snapshot_id)?;
        if snapshot.state != SnapshotState::Sealed {
            return Err(ExperimentError::SnapshotNotUsable(request.snapshot_id));
        }
        let id = ObjectId::new();
        transaction.execute(
            "INSERT INTO research_runs
             (id, objective_hash, policy_hash, snapshot_id, state, created_at_ns, updated_at_ns)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)",
            params![
                id.to_string(),
                request.objective_hash.to_string(),
                request.policy_hash.to_string(),
                request.snapshot_id.to_string(),
                ResearchRunState::Running.as_str(),
                now.unix_nanos()
            ],
        )?;
        insert_budget(&transaction, id, request.budget)?;
        append_audit(
            &transaction,
            &request.actor,
            "research_run.created",
            "research_run",
            id,
            None,
            &request.trace_id,
            now,
        )?;
        save_idempotent(
            &transaction,
            "create_run",
            &request.idempotency_key,
            request_hash,
            "research_run",
            id,
            now,
        )?;
        let run = read_run(&transaction, id)?;
        transaction.commit()?;
        Ok(run)
    }

    /// Reads one research run.
    ///
    /// # Errors
    ///
    /// Returns an error when it is missing or corrupt.
    pub fn get_run(&self, id: ObjectId) -> Result<ResearchRun, ExperimentError> {
        read_run(&self.connection()?, id)
    }

    /// Idempotently applies a valid research-run lifecycle transition.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid transitions, missing runs, or idempotency conflicts.
    pub fn transition_run(&self, request: &TransitionRun) -> Result<ResearchRun, ExperimentError> {
        let request_hash = hash_canonical_json(request)?;
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(id) = find_idempotent(
            &transaction,
            "transition_run",
            &request.idempotency_key,
            request_hash,
        )? {
            let run = read_run(&transaction, id)?;
            transaction.commit()?;
            return Ok(run);
        }
        let run = read_run(&transaction, request.run_id)?;
        if !valid_run_transition(run.state, request.state) {
            return Err(ExperimentError::InvalidRunTransition {
                from: run.state.as_str(),
                to: request.state.as_str(),
            });
        }
        transaction.execute(
            "UPDATE research_runs SET state = ?2, updated_at_ns = ?3 WHERE id = ?1",
            params![run.id.to_string(), request.state.as_str(), now.unix_nanos()],
        )?;
        append_audit(
            &transaction,
            &request.actor,
            "research_run.transitioned",
            "research_run",
            run.id,
            Some(&request.reason),
            &request.trace_id,
            now,
        )?;
        save_idempotent(
            &transaction,
            "transition_run",
            &request.idempotency_key,
            request_hash,
            "research_run",
            run.id,
            now,
        )?;
        let transitioned = read_run(&transaction, run.id)?;
        transaction.commit()?;
        Ok(transitioned)
    }

    /// Returns the current total/reserved/consumed budget projection.
    ///
    /// # Errors
    ///
    /// Returns an error when the run budget is missing or corrupt.
    pub fn budget_state(&self, run_id: ObjectId) -> Result<BudgetState, ExperimentError> {
        read_budget(&self.connection()?, run_id)
    }

    /// Registers a compiled candidate without allowing callers to manufacture later states.
    ///
    /// # Errors
    ///
    /// Returns an error for a missing/non-running run, database failure, or idempotency conflict.
    pub fn create_candidate(
        &self,
        request: &CreateCandidate,
    ) -> Result<Candidate, ExperimentError> {
        let request_hash = hash_canonical_json(request)?;
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let run = read_run(&transaction, request.run_id)?;
        if run.state != ResearchRunState::Running {
            return Err(ExperimentError::RunNotRunning(request.run_id));
        }
        if let Some(id) = find_idempotent(
            &transaction,
            "create_candidate",
            &request.idempotency_key,
            request_hash,
        )? {
            let candidate = read_candidate(&transaction, id)?;
            transaction.commit()?;
            return Ok(candidate);
        }
        ensure_wall_budget(&transaction, request.run_id, now)?;
        consume_candidate_budget(&transaction, request.run_id)?;
        let id = ObjectId::new();
        transaction.execute(
            "INSERT INTO candidates
             (id, run_id, factor_spec_hash, family_fingerprint, plan_hash, state, created_at_ns)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                id.to_string(),
                request.run_id.to_string(),
                request.factor_spec_hash.to_string(),
                request.family_fingerprint.to_string(),
                request.plan_hash.to_string(),
                CandidateState::Compiled.as_str(),
                now.unix_nanos()
            ],
        )?;
        append_audit(
            &transaction,
            &request.actor,
            "candidate.compiled",
            "candidate",
            id,
            None,
            &request.trace_id,
            now,
        )?;
        save_idempotent(
            &transaction,
            "create_candidate",
            &request.idempotency_key,
            request_hash,
            "candidate",
            id,
            now,
        )?;
        let candidate = read_candidate(&transaction, id)?;
        transaction.commit()?;
        Ok(candidate)
    }

    /// Reads one candidate.
    ///
    /// # Errors
    ///
    /// Returns an error when it is missing or corrupt.
    pub fn get_candidate(&self, id: ObjectId) -> Result<Candidate, ExperimentError> {
        read_candidate(&self.connection()?, id)
    }

    /// Lists candidates for one run in creation order.
    ///
    /// # Errors
    ///
    /// Returns an error for database or persisted identity failures.
    pub fn candidates_for_run(&self, run_id: ObjectId) -> Result<Vec<Candidate>, ExperimentError> {
        let connection = self.connection()?;
        let ids = query_ids(
            &connection,
            "SELECT id FROM candidates WHERE run_id = ?1 ORDER BY created_at_ns, id",
            run_id,
        )?;
        ids.into_iter()
            .map(|id| read_candidate(&connection, id))
            .collect()
    }

    /// Reads one immutable Factor Version and all append-only promotion lineages.
    ///
    /// # Errors
    ///
    /// Returns an error when the version is missing or persisted state is corrupt.
    pub fn get_factor_version(&self, id: ObjectId) -> Result<FactorVersion, ExperimentError> {
        read_factor_version(&self.connection()?, id)
    }

    /// Resolves the Factor Version created by one promoted Candidate.
    ///
    /// # Errors
    ///
    /// Returns an error for database or persisted identity failures.
    pub fn factor_version_for_candidate(
        &self,
        candidate_id: ObjectId,
    ) -> Result<Option<FactorVersion>, ExperimentError> {
        let connection = self.connection()?;
        let id = connection
            .query_row(
                "SELECT factor_version_id FROM factor_version_promotions WHERE candidate_id = ?1",
                [candidate_id.to_string()],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        id.map(|value| object_id(value, "factor version"))
            .transpose()?
            .map(|id| read_factor_version(&connection, id))
            .transpose()
    }

    /// Lists distinct Factor Versions promoted by one run.
    ///
    /// # Errors
    ///
    /// Returns an error for database or persisted identity failures.
    pub fn factor_versions_for_run(
        &self,
        run_id: ObjectId,
    ) -> Result<Vec<FactorVersion>, ExperimentError> {
        let connection = self.connection()?;
        let ids = query_ids(
            &connection,
            "SELECT factor_version_id FROM factor_version_promotions
             WHERE run_id = ?1 GROUP BY factor_version_id
             ORDER BY MIN(created_at_ns), factor_version_id",
            run_id,
        )?;
        ids.into_iter()
            .map(|id| read_factor_version(&connection, id))
            .collect()
    }

    /// Idempotently deprecates or archives a Factor Version without mutating its identity.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid lifecycle transitions, missing versions, or idempotency
    /// conflicts.
    pub fn transition_factor_version(
        &self,
        request: &TransitionFactorVersion,
    ) -> Result<FactorVersion, ExperimentError> {
        let request_hash = hash_canonical_json(request)?;
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(id) = find_idempotent(
            &transaction,
            "transition_factor_version",
            &request.idempotency_key,
            request_hash,
        )? {
            let version = read_factor_version(&transaction, id)?;
            transaction.commit()?;
            return Ok(version);
        }
        let version = read_factor_version(&transaction, request.factor_version_id)?;
        if !valid_factor_version_transition(version.state, request.state) {
            return Err(ExperimentError::InvalidFactorVersionTransition {
                from: version.state.as_str(),
                to: request.state.as_str(),
            });
        }
        transaction.execute(
            "UPDATE factor_versions SET state = ?2, updated_at_ns = ?3 WHERE id = ?1",
            params![
                version.id.to_string(),
                request.state.as_str(),
                now.unix_nanos()
            ],
        )?;
        append_audit(
            &transaction,
            &request.actor,
            "factor_version.transitioned",
            "factor_version",
            version.id,
            Some(&request.reason),
            &request.trace_id,
            now,
        )?;
        save_idempotent(
            &transaction,
            "transition_factor_version",
            &request.idempotency_key,
            request_hash,
            "factor_version",
            version.id,
            now,
        )?;
        let transitioned = read_factor_version(&transaction, version.id)?;
        transaction.commit()?;
        Ok(transitioned)
    }

    /// Persists a verified optimizer batch and every planned trial atomically before execution.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid search lineage, a non-running run, or idempotency conflicts.
    pub fn create_mining_study(
        &self,
        request: &CreateMiningStudy,
    ) -> Result<MiningStudy, ExperimentError> {
        request.search_batch.verify(&request.search_plan)?;
        if !versioned_metric(&request.objective_metric_id) {
            return Err(ExperimentError::InvalidMiningObjective);
        }
        let request_hash = hash_canonical_json(request)?;
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let run = read_run(&transaction, request.run_id)?;
        if run.state != ResearchRunState::Running {
            return Err(ExperimentError::RunNotRunning(run.id));
        }
        if let Some(id) = find_idempotent(
            &transaction,
            "create_mining_study",
            &request.idempotency_key,
            request_hash,
        )? {
            let study = read_mining_study(&transaction, id)?;
            transaction.commit()?;
            return Ok(study);
        }
        ensure_wall_budget(&transaction, request.run_id, now)?;
        let id = ObjectId::new();
        transaction.execute(
            "INSERT INTO mining_studies
             (id, run_id, plan_hash, family_fingerprint, search_plan_json,
              objective_metric_id, state, current_rung, created_at_ns, updated_at_ns)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, ?8, ?8)",
            params![
                id.to_string(),
                run.id.to_string(),
                request.search_batch.plan_hash.to_string(),
                request.search_batch.family_fingerprint.to_string(),
                serialize(&request.search_plan)?,
                request.objective_metric_id,
                MiningStudyState::Running.as_str(),
                now.unix_nanos()
            ],
        )?;
        for trial in &request.search_batch.trials {
            insert_mining_trial(&transaction, id, trial, now)?;
        }
        append_audit(
            &transaction,
            &request.actor,
            "mining_study.created",
            "mining_study",
            id,
            Some(&format!("{} trials", request.search_batch.trials.len())),
            &request.trace_id,
            now,
        )?;
        save_idempotent(
            &transaction,
            "create_mining_study",
            &request.idempotency_key,
            request_hash,
            "mining_study",
            id,
            now,
        )?;
        let study = read_mining_study(&transaction, id)?;
        transaction.commit()?;
        Ok(study)
    }

    /// Reads one mining study.
    ///
    /// # Errors
    ///
    /// Returns an error when it is missing or corrupt.
    pub fn get_mining_study(&self, id: ObjectId) -> Result<MiningStudy, ExperimentError> {
        read_mining_study(&self.connection()?, id)
    }

    /// Lists mining studies for one research run.
    ///
    /// # Errors
    ///
    /// Returns an error for database or persisted identity failures.
    pub fn mining_studies_for_run(
        &self,
        run_id: ObjectId,
    ) -> Result<Vec<MiningStudy>, ExperimentError> {
        let connection = self.connection()?;
        let ids = query_ids(
            &connection,
            "SELECT id FROM mining_studies WHERE run_id = ?1 ORDER BY created_at_ns, id",
            run_id,
        )?;
        ids.into_iter()
            .map(|id| read_mining_study(&connection, id))
            .collect()
    }

    /// Lists all optimizer trials for a study in rung/trial identity order.
    ///
    /// # Errors
    ///
    /// Returns an error for missing studies or corrupt persisted trials.
    pub fn mining_trials(&self, study_id: ObjectId) -> Result<Vec<MiningTrial>, ExperimentError> {
        let connection = self.connection()?;
        read_mining_study(&connection, study_id)?;
        let mut statement = connection.prepare(
            "SELECT trial_id FROM mining_trials
             WHERE study_id = ?1 ORDER BY rung, trial_id",
        )?;
        let ids = statement
            .query_map([study_id.to_string()], |row| row.get::<_, String>(0))?
            .map(|result| {
                result
                    .map_err(ExperimentError::from)
                    .and_then(|value| content_hash(value, "mining trial"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        ids.into_iter()
            .map(|trial_id| read_mining_trial(&connection, study_id, trial_id))
            .collect()
    }

    /// Attaches a compiled candidate to a planned trial after validating all immutable lineage.
    ///
    /// # Errors
    ///
    /// Returns an error for missing objects or run/family/spec mismatch.
    pub fn link_mining_candidate(
        &self,
        request: &LinkMiningCandidate,
    ) -> Result<MiningTrial, ExperimentError> {
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let study = read_mining_study(&transaction, request.study_id)?;
        let trial = read_mining_trial(&transaction, request.study_id, request.trial_id)?;
        let candidate = read_candidate(&transaction, request.candidate_id)?;
        if candidate.run_id != study.run_id
            || candidate.family_fingerprint != study.family_fingerprint
            || candidate.factor_spec_hash != trial.trial.factor_spec_hash
        {
            return Err(ExperimentError::MiningLineageMismatch);
        }
        if let Some(existing) = trial.candidate_id {
            if existing != candidate.id {
                return Err(ExperimentError::MiningLineageMismatch);
            }
            transaction.commit()?;
            return Ok(trial);
        }
        transaction.execute(
            "UPDATE mining_trials SET candidate_id = ?3, state = ?4, updated_at_ns = ?5
             WHERE study_id = ?1 AND trial_id = ?2",
            params![
                study.id.to_string(),
                request.trial_id.to_string(),
                candidate.id.to_string(),
                MiningTrialState::CandidateReady.as_str(),
                now.unix_nanos()
            ],
        )?;
        append_audit(
            &transaction,
            &request.actor,
            "mining_trial.candidate_linked",
            "candidate",
            candidate.id,
            Some(&request.trial_id.to_string()),
            &request.trace_id,
            now,
        )?;
        let linked = read_mining_trial(&transaction, study.id, request.trial_id)?;
        transaction.commit()?;
        Ok(linked)
    }

    /// Attaches a governed experiment to a candidate-linked trial.
    ///
    /// # Errors
    ///
    /// Returns an error for missing objects or experiment/candidate/run mismatch.
    pub fn link_mining_experiment(
        &self,
        request: &LinkMiningExperiment,
    ) -> Result<MiningTrial, ExperimentError> {
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let study = read_mining_study(&transaction, request.study_id)?;
        let trial = read_mining_trial(&transaction, request.study_id, request.trial_id)?;
        let experiment = read_experiment(&transaction, request.experiment_id)?;
        if experiment.descriptor.run_id != study.run_id
            || Some(experiment.descriptor.candidate_id) != trial.candidate_id
            || experiment.descriptor.view != EvaluationView::Exploration
        {
            return Err(ExperimentError::MiningLineageMismatch);
        }
        if let Some(existing) = trial.experiment_id {
            if existing != experiment.id {
                return Err(ExperimentError::MiningLineageMismatch);
            }
            transaction.commit()?;
            return Ok(trial);
        }
        let state = mining_trial_state(experiment.state);
        transaction.execute(
            "UPDATE mining_trials SET experiment_id = ?3, state = ?4, updated_at_ns = ?5
             WHERE study_id = ?1 AND trial_id = ?2",
            params![
                study.id.to_string(),
                request.trial_id.to_string(),
                experiment.id.to_string(),
                state.as_str(),
                now.unix_nanos()
            ],
        )?;
        append_audit(
            &transaction,
            &request.actor,
            "mining_trial.experiment_linked",
            "experiment",
            experiment.id,
            Some(&request.trial_id.to_string()),
            &request.trace_id,
            now,
        )?;
        let linked = read_mining_trial(&transaction, study.id, request.trial_id)?;
        transaction.commit()?;
        Ok(linked)
    }

    /// Synchronizes one trial from its Experiment/Evidence and extracts the policy-owned metric.
    ///
    /// # Errors
    ///
    /// Returns an error for incomplete lineage or missing/invalid healthy objective Evidence.
    pub fn sync_mining_trial(
        &self,
        study_id: ObjectId,
        trial_id: ContentHash,
    ) -> Result<MiningTrial, ExperimentError> {
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let study = read_mining_study(&transaction, study_id)?;
        let trial = read_mining_trial(&transaction, study_id, trial_id)?;
        let experiment_id = trial
            .experiment_id
            .ok_or(ExperimentError::MiningLineageMismatch)?;
        let experiment = read_experiment(&transaction, experiment_id)?;
        let state = mining_trial_state(experiment.state);
        let (evidence_id, objective_value) = if experiment.state == ExperimentState::Succeeded {
            let evidence_id = experiment
                .evidence_id
                .ok_or(ExperimentError::MiningLineageMismatch)?;
            let evidence = read_evidence(&transaction, evidence_id)?;
            if !evidence.healthy {
                return Err(ExperimentError::MissingMiningObjective {
                    metric: study.objective_metric_id,
                });
            }
            let value = evidence
                .bundle
                .metrics
                .iter()
                .find(|metric| metric.metric_id == study.objective_metric_id)
                .filter(|metric| metric.valid)
                .and_then(|metric| metric.value)
                .filter(|value| value.is_finite())
                .ok_or_else(|| ExperimentError::MissingMiningObjective {
                    metric: study.objective_metric_id.clone(),
                })?;
            (Some(evidence_id), Some(value))
        } else {
            (None, None)
        };
        if trial.state == state
            && trial.evidence_id == evidence_id
            && trial.objective_value.map(f64::to_bits) == objective_value.map(f64::to_bits)
        {
            transaction.commit()?;
            return Ok(trial);
        }
        transaction.execute(
            "UPDATE mining_trials SET state = ?3, evidence_id = ?4, objective_value = ?5,
             updated_at_ns = ?6 WHERE study_id = ?1 AND trial_id = ?2",
            params![
                study.id.to_string(),
                trial_id.to_string(),
                state.as_str(),
                evidence_id.map(|id| id.to_string()),
                objective_value,
                now.unix_nanos()
            ],
        )?;
        update_mining_study_projection(&transaction, &study, now)?;
        let synced = read_mining_trial(&transaction, study.id, trial_id)?;
        transaction.commit()?;
        Ok(synced)
    }

    /// Marks a generated trial failed while retaining it in family attempt accounting.
    ///
    /// # Errors
    ///
    /// Returns an error for missing trials or persistence failures.
    pub fn fail_mining_trial(
        &self,
        study_id: ObjectId,
        trial_id: ContentHash,
        failure_code: &str,
        actor: &str,
        trace_id: &str,
    ) -> Result<MiningTrial, ExperimentError> {
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let study = read_mining_study(&transaction, study_id)?;
        let trial = read_mining_trial(&transaction, study_id, trial_id)?;
        if trial.state == MiningTrialState::Succeeded {
            return Err(ExperimentError::MiningLineageMismatch);
        }
        transaction.execute(
            "UPDATE mining_trials SET state = ?3, failure_code = ?4, updated_at_ns = ?5
             WHERE study_id = ?1 AND trial_id = ?2",
            params![
                study.id.to_string(),
                trial_id.to_string(),
                MiningTrialState::Failed.as_str(),
                failure_code,
                now.unix_nanos()
            ],
        )?;
        update_mining_study_projection(&transaction, &study, now)?;
        append_audit(
            &transaction,
            actor,
            "mining_trial.failed",
            "mining_study",
            study.id,
            Some(failure_code),
            trace_id,
            now,
        )?;
        let failed = read_mining_trial(&transaction, study.id, trial_id)?;
        transaction.commit()?;
        Ok(failed)
    }

    /// Atomically appends the next halving rung, or completes the study when no trials remain.
    ///
    /// # Errors
    ///
    /// Returns an error unless the expected rung is terminal and every next trial is verified.
    pub fn advance_mining_study(
        &self,
        request: &AdvanceMiningStudy,
    ) -> Result<MiningStudy, ExperimentError> {
        let request_hash = hash_canonical_json(request)?;
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(id) = find_idempotent(
            &transaction,
            "advance_mining_study",
            &request.idempotency_key,
            request_hash,
        )? {
            let study = read_mining_study(&transaction, id)?;
            transaction.commit()?;
            return Ok(study);
        }
        let study = read_mining_study(&transaction, request.study_id)?;
        if study.current_rung != request.expected_current_rung
            || study.state != MiningStudyState::AwaitingEvidence
        {
            return Err(ExperimentError::MiningLineageMismatch);
        }
        let next_rung =
            study
                .current_rung
                .checked_add(1)
                .ok_or(ExperimentError::IntegerOverflow {
                    field: "mining rung",
                })?;
        for trial in &request.next_trials {
            trial.verify(study.plan_hash, study.family_fingerprint)?;
            if trial.rung != next_rung {
                return Err(ExperimentError::MiningLineageMismatch);
            }
        }
        let (state, current_rung) = if request.next_trials.is_empty() {
            (MiningStudyState::Completed, study.current_rung)
        } else {
            for trial in &request.next_trials {
                insert_mining_trial(&transaction, study.id, trial, now)?;
            }
            (MiningStudyState::Running, next_rung)
        };
        transaction.execute(
            "UPDATE mining_studies SET state = ?2, current_rung = ?3, updated_at_ns = ?4
             WHERE id = ?1",
            params![
                study.id.to_string(),
                state.as_str(),
                i64::from(current_rung),
                now.unix_nanos()
            ],
        )?;
        append_audit(
            &transaction,
            &request.actor,
            if request.next_trials.is_empty() {
                "mining_study.completed"
            } else {
                "mining_study.rung_advanced"
            },
            "mining_study",
            study.id,
            Some(&format!("{} trials", request.next_trials.len())),
            &request.trace_id,
            now,
        )?;
        save_idempotent(
            &transaction,
            "advance_mining_study",
            &request.idempotency_key,
            request_hash,
            "mining_study",
            study.id,
            now,
        )?;
        let advanced = read_mining_study(&transaction, study.id)?;
        transaction.commit()?;
        Ok(advanced)
    }

    /// Marks a partially scheduled study budget-exhausted without discarding planned trials.
    ///
    /// # Errors
    ///
    /// Returns an error for missing studies or persistence failures.
    pub fn mark_mining_study_budget_exhausted(
        &self,
        study_id: ObjectId,
        actor: &str,
        trace_id: &str,
    ) -> Result<MiningStudy, ExperimentError> {
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let study = read_mining_study(&transaction, study_id)?;
        transaction.execute(
            "UPDATE mining_studies SET state = ?2, updated_at_ns = ?3 WHERE id = ?1",
            params![
                study.id.to_string(),
                MiningStudyState::BudgetExhausted.as_str(),
                now.unix_nanos()
            ],
        )?;
        append_audit(
            &transaction,
            actor,
            "mining_study.budget_exhausted",
            "mining_study",
            study.id,
            None,
            trace_id,
            now,
        )?;
        let updated = read_mining_study(&transaction, study.id)?;
        transaction.commit()?;
        Ok(updated)
    }

    /// Atomically registers an immutable fitted model and its verified component lineage.
    ///
    /// # Errors
    ///
    /// Returns an error for a mutated model, candidate/study/component ownership mismatch,
    /// unhealthy source Evidence, unverified source manifests, or idempotency/database failure.
    #[allow(clippy::too_many_lines)]
    pub fn register_model_candidate(
        &self,
        request: &RegisterModelCandidate,
    ) -> Result<ModelCandidate, ExperimentError> {
        request.model.verify_hash()?;
        let mut components = request.components.clone();
        components.sort_by_key(|component| component.factor_id);
        if components != request.components
            || components.is_empty()
            || components
                .windows(2)
                .any(|pair| pair[0].factor_id == pair[1].factor_id)
            || components
                .iter()
                .map(|component| component.factor_id)
                .collect::<Vec<_>>()
                != request.model.components
        {
            return Err(ExperimentError::ModelLineageMismatch);
        }
        for component in &components {
            let manifest = self.verified_artifact_manifest(component.source_experiment_id)?;
            let factor_hash = manifest
                .outputs
                .iter()
                .find(|output| output.role == "factor_values")
                .map(|output| output.content_hash)
                .ok_or(ExperimentError::ModelLineageMismatch)?;
            if manifest.manifest_hash != Some(component.source_manifest_hash)
                || factor_hash != component.factor_values_hash
            {
                return Err(ExperimentError::ModelLineageMismatch);
            }
        }
        let request_hash = hash_canonical_json(request)?;
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(id) = find_idempotent(
            &transaction,
            "register_model_candidate",
            &request.idempotency_key,
            request_hash,
        )? {
            let model = read_model_candidate(&transaction, id)?
                .ok_or(ExperimentError::ModelCandidateNotFound(id))?;
            transaction.commit()?;
            return Ok(model);
        }
        let candidate = read_candidate(&transaction, request.candidate_id)?;
        let study = read_mining_study(&transaction, request.study_id)?;
        if candidate.run_id != study.run_id
            || candidate.factor_spec_hash != request.model.model_hash
            || candidate.plan_hash != request.model.model_hash
        {
            return Err(ExperimentError::ModelLineageMismatch);
        }
        for component in &components {
            let source_candidate = read_candidate(&transaction, component.candidate_id)?;
            let experiment = read_experiment(&transaction, component.source_experiment_id)?;
            let evidence = read_evidence(&transaction, component.source_evidence_id)?;
            let novelty = read_evidence(&transaction, component.novelty_evidence_id)?;
            let novelty_passed = novelty
                .bundle
                .metrics
                .iter()
                .any(|metric| metric.metric_id == "novelty@1" && metric.valid)
                && novelty
                    .bundle
                    .hard_gates
                    .iter()
                    .any(|gate| gate.metric == "novelty@1" && gate.passed);
            if source_candidate.run_id != candidate.run_id
                || source_candidate.factor_spec_hash != component.factor_id
                || experiment.descriptor.candidate_id != source_candidate.id
                || experiment.state != ExperimentState::Succeeded
                || experiment.evidence_id != Some(evidence.id)
                || !evidence.healthy
                || novelty.candidate_id != source_candidate.id
                || !novelty.healthy
                || !novelty_passed
            {
                return Err(ExperimentError::ModelLineageMismatch);
            }
        }
        transaction.execute(
            "INSERT INTO model_candidates
             (candidate_id, study_id, model_hash, model_json, components_json, created_at_ns)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                candidate.id.to_string(),
                study.id.to_string(),
                request.model.model_hash.to_string(),
                serialize(&request.model)?,
                serialize(&components)?,
                now.unix_nanos()
            ],
        )?;
        append_audit(
            &transaction,
            &request.actor,
            "model_candidate.registered",
            "candidate",
            candidate.id,
            Some(&request.model.model_hash.to_string()),
            &request.trace_id,
            now,
        )?;
        save_idempotent(
            &transaction,
            "register_model_candidate",
            &request.idempotency_key,
            request_hash,
            "candidate",
            candidate.id,
            now,
        )?;
        let model = read_model_candidate(&transaction, candidate.id)?
            .ok_or(ExperimentError::ModelCandidateNotFound(candidate.id))?;
        transaction.commit()?;
        Ok(model)
    }

    /// Gets a fitted-model Candidate, or `None` for a normal compiled factor Candidate.
    ///
    /// # Errors
    ///
    /// Returns an error for database, JSON, or persisted identity corruption.
    pub fn model_candidate(
        &self,
        candidate_id: ObjectId,
    ) -> Result<Option<ModelCandidate>, ExperimentError> {
        read_model_candidate(&self.connection()?, candidate_id)
    }

    /// Lists fitted-model Candidates for one run in stable creation order.
    ///
    /// # Errors
    ///
    /// Returns an error for database, JSON, or persisted identity corruption.
    pub fn model_candidates_for_run(
        &self,
        run_id: ObjectId,
    ) -> Result<Vec<ModelCandidate>, ExperimentError> {
        let connection = self.connection()?;
        let mut statement = connection.prepare(
            "SELECT m.candidate_id FROM model_candidates m
             JOIN candidates c ON c.id = m.candidate_id
             WHERE c.run_id = ?1 ORDER BY m.created_at_ns, m.candidate_id",
        )?;
        let ids = statement
            .query_map([run_id.to_string()], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        ids.into_iter()
            .map(|id| {
                let id = object_id(id, "model candidate ID")?;
                read_model_candidate(&connection, id)?
                    .ok_or(ExperimentError::ModelCandidateNotFound(id))
            })
            .collect()
    }

    /// Hashes every `SQLite` fact that can change the policy-owned promotion frontier.
    ///
    /// Gateways read this value before and after computing dimensions, then the promotion
    /// transaction verifies it once more to close concurrent Evidence/model/candidate races.
    ///
    /// # Errors
    ///
    /// Returns an error for missing runs, corrupt persisted facts, or canonical hashing failure.
    pub fn promotion_state_hash(&self, run_id: ObjectId) -> Result<ContentHash, ExperimentError> {
        promotion_state_hash(&self.connection()?, run_id)
    }

    /// Atomically authorizes split access, reserves budget, and creates an experiment.
    ///
    /// # Errors
    ///
    /// Returns an error for authorization/access/budget failures, invalid lineage,
    /// database failures, or an idempotency conflict. Denials are always audited.
    #[allow(clippy::too_many_lines)]
    pub fn create_experiment(
        &self,
        grant: &AccessGrant,
        request: &CreateExperiment,
    ) -> Result<Experiment, ExperimentError> {
        let request_hash = hash_canonical_json(request)?;
        let experiment_key = hash_canonical_json(&request.descriptor)?;
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let required = capability_for_view(request.descriptor.view);
        if !grant.capabilities.contains(&required) {
            append_audit(
                &transaction,
                &grant.actor,
                "experiment.authorization_denied",
                "candidate",
                request.descriptor.candidate_id,
                Some(required.name()),
                &request.trace_id,
                now,
            )?;
            transaction.commit()?;
            return Err(ExperimentError::AuthorizationDenied {
                capability: required.name(),
            });
        }
        let run = read_run(&transaction, request.descriptor.run_id)?;
        if run.state != ResearchRunState::Running {
            return Err(ExperimentError::RunNotRunning(run.id));
        }
        let candidate = read_candidate(&transaction, request.descriptor.candidate_id)?;
        if candidate.run_id != run.id {
            return Err(ExperimentError::CandidateRunMismatch {
                run_id: run.id,
                candidate_id: candidate.id,
            });
        }
        if request.descriptor.snapshot_id != run.snapshot_id {
            return Err(ExperimentError::SnapshotMismatch {
                expected: run.snapshot_id,
                actual: request.descriptor.snapshot_id,
            });
        }
        if read_registered_snapshot_set(&transaction, run.snapshot_id)?.state
            != SnapshotState::Sealed
        {
            return Err(ExperimentError::SnapshotNotUsable(run.snapshot_id));
        }
        if request.descriptor.plan_hash != candidate.plan_hash {
            return Err(ExperimentError::CandidatePlanMismatch);
        }
        if let Some(id) = find_idempotent(
            &transaction,
            "create_experiment",
            &request.idempotency_key,
            request_hash,
        )? {
            let experiment = read_experiment(&transaction, id)?;
            append_audit(
                &transaction,
                &grant.actor,
                "experiment.idempotency_reused",
                "experiment",
                experiment.id,
                Some(&request.idempotency_key),
                &request.trace_id,
                now,
            )?;
            transaction.commit()?;
            return Ok(experiment);
        }
        if let Some(id) = find_experiment_by_key(&transaction, experiment_key)? {
            save_idempotent(
                &transaction,
                "create_experiment",
                &request.idempotency_key,
                request_hash,
                "experiment",
                id,
                now,
            )?;
            let experiment = read_experiment(&transaction, id)?;
            append_audit(
                &transaction,
                &grant.actor,
                "experiment.cache_reused",
                "experiment",
                experiment.id,
                Some(&experiment_key.to_string()),
                &request.trace_id,
                now,
            )?;
            transaction.commit()?;
            return Ok(experiment);
        }
        ensure_wall_budget(&transaction, run.id, now)?;
        enforce_and_increment_access(&transaction, grant, &candidate, request.descriptor.view)?;
        reserve_budget(&transaction, run.id, request.reserve)?;
        let id = ObjectId::new();
        transaction.execute(
            "INSERT INTO experiments
             (id, experiment_key, run_id, candidate_id, snapshot_id, view, descriptor_json,
              state, reserved_experiments, reserved_scan_bytes, reserved_cpu_seconds,
              trace_id, created_at_ns)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            params![
                id.to_string(),
                experiment_key.to_string(),
                run.id.to_string(),
                candidate.id.to_string(),
                run.snapshot_id.to_string(),
                view_name(request.descriptor.view),
                serialize(&request.descriptor)?,
                ExperimentState::Pending.as_str(),
                to_sql(request.reserve.experiments, "reserve.experiments")?,
                to_sql(request.reserve.scan_bytes, "reserve.scan_bytes")?,
                to_sql(request.reserve.cpu_seconds, "reserve.cpu_seconds")?,
                request.trace_id,
                now.unix_nanos()
            ],
        )?;
        append_audit(
            &transaction,
            &grant.actor,
            "experiment.created",
            "experiment",
            id,
            Some(view_name(request.descriptor.view)),
            &request.trace_id,
            now,
        )?;
        save_idempotent(
            &transaction,
            "create_experiment",
            &request.idempotency_key,
            request_hash,
            "experiment",
            id,
            now,
        )?;
        let experiment = read_experiment(&transaction, id)?;
        transaction.commit()?;
        Ok(experiment)
    }

    /// Reads an experiment and its current attempt/evidence projection.
    ///
    /// # Errors
    ///
    /// Returns an error when it is missing or corrupt.
    pub fn get_experiment(&self, id: ObjectId) -> Result<Experiment, ExperimentError> {
        read_experiment(&self.connection()?, id)
    }

    /// Resolves and verifies the committed artifact manifest for a succeeded Experiment.
    ///
    /// The attempt identity comes from `SQLite`, never directory discovery. The manifest and all
    /// referenced bytes are re-hashed, then cross-checked against the persisted Experiment fact.
    ///
    /// # Errors
    ///
    /// Returns an error unless the Experiment and one of its attempts succeeded with matching,
    /// complete, untampered artifact lineage.
    pub fn verified_artifact_manifest(
        &self,
        experiment_id: ObjectId,
    ) -> Result<fh_batch::ArtifactManifest, ExperimentError> {
        let connection = self.connection()?;
        let experiment = read_experiment(&connection, experiment_id)?;
        if experiment.state != ExperimentState::Succeeded {
            return Err(ExperimentError::ExperimentArtifactUnavailable(
                experiment_id,
            ));
        }
        let attempt_id = connection
            .query_row(
                "SELECT id FROM attempts
                 WHERE experiment_id = ?1 AND state = ?2
                 ORDER BY ordinal DESC LIMIT 1",
                params![experiment_id.to_string(), AttemptState::Succeeded.as_str()],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .ok_or(ExperimentError::ExperimentArtifactUnavailable(
                experiment_id,
            ))?;
        let attempt_id = object_id(attempt_id, "artifact attempt ID")?;
        let manifest_path = self
            .artifact_workspace
            .join("artifacts/experiments")
            .join(experiment_id.to_string())
            .join(format!("attempt={attempt_id}"))
            .join("manifest.json");
        let manifest: fh_batch::ArtifactManifest =
            serde_json::from_slice(&fs::read(manifest_path)?)?;
        manifest.verify(&self.artifact_workspace)?;
        if manifest.experiment_id != experiment_id
            || manifest.attempt_id != attempt_id
            || manifest.manifest_hash != experiment.artifact_manifest_hash
        {
            return Err(ExperimentError::ArtifactIdentityMismatch);
        }
        Ok(manifest)
    }

    /// Reads one Parquet role from a succeeded, re-verified Experiment artifact.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid Experiment/attempt state, tampering, missing role, or invalid
    /// Parquet/Arrow metadata.
    pub fn read_verified_parquet(
        &self,
        experiment_id: ObjectId,
        role: &str,
    ) -> Result<arrow_array::RecordBatch, ExperimentError> {
        let manifest = self.verified_artifact_manifest(experiment_id)?;
        Ok(fh_batch::read_verified_parquet(
            &self.artifact_workspace,
            &manifest,
            role,
        )?)
    }

    /// Reads one JSON role from a succeeded, re-verified Experiment artifact.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid Experiment/attempt state, tampering, role mismatch, or JSON
    /// decoding failure.
    pub fn read_verified_json<T: serde::de::DeserializeOwned>(
        &self,
        experiment_id: ObjectId,
        role: &str,
    ) -> Result<T, ExperimentError> {
        let manifest = self.verified_artifact_manifest(experiment_id)?;
        Ok(fh_batch::read_verified_json(
            &self.artifact_workspace,
            &manifest,
            role,
        )?)
    }

    /// Publishes an in-memory Rust executor artifact inside the configured workspace.
    ///
    /// The workspace path remains server-owned and is never accepted through an Agent request.
    ///
    /// # Errors
    ///
    /// Returns an error for unsafe payload metadata, filesystem/Parquet failures, or conflicts.
    pub fn publish_artifact(
        &self,
        experiment_id: ObjectId,
        attempt_id: ObjectId,
        inputs: fh_batch::ArtifactInputs,
        artifact_type: fh_batch::ArtifactType,
        payloads: &[fh_batch::ArtifactPayload<'_>],
    ) -> Result<fh_batch::PublishedArtifact, ExperimentError> {
        Ok(fh_batch::publish_artifact(
            &self.artifact_workspace,
            experiment_id,
            attempt_id,
            inputs,
            artifact_type,
            payloads,
        )?)
    }

    /// Lists experiments for one run in creation order.
    ///
    /// # Errors
    ///
    /// Returns an error for database or persisted identity failures.
    pub fn experiments_for_run(
        &self,
        run_id: ObjectId,
    ) -> Result<Vec<Experiment>, ExperimentError> {
        let connection = self.connection()?;
        let ids = query_ids(
            &connection,
            "SELECT id FROM experiments WHERE run_id = ?1 ORDER BY created_at_ns, id",
            run_id,
        )?;
        ids.into_iter()
            .map(|id| read_experiment(&connection, id))
            .collect()
    }

    /// Lists every worker attempt for one run in experiment/ordinal order.
    ///
    /// # Errors
    ///
    /// Returns an error for database or persisted identity failures.
    pub fn attempts_for_run(
        &self,
        run_id: ObjectId,
    ) -> Result<Vec<ExperimentAttempt>, ExperimentError> {
        let connection = self.connection()?;
        let mut statement = connection.prepare(
            "SELECT a.id FROM attempts a
             JOIN experiments e ON e.id = a.experiment_id
             WHERE e.run_id = ?1 ORDER BY e.created_at_ns, a.ordinal, a.id",
        )?;
        let ids = statement
            .query_map([run_id.to_string()], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        ids.into_iter()
            .map(|id| read_attempt(&connection, object_id(id, "attempt ID")?))
            .collect()
    }

    /// Idempotently starts a new worker attempt and moves the experiment to running.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid transitions, missing objects, or idempotency conflicts.
    pub fn begin_attempt(
        &self,
        request: &BeginAttempt,
    ) -> Result<ExperimentAttempt, ExperimentError> {
        let request_hash = hash_canonical_json(request)?;
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(id) = find_idempotent(
            &transaction,
            "begin_attempt",
            &request.idempotency_key,
            request_hash,
        )? {
            let attempt = read_attempt(&transaction, id)?;
            transaction.commit()?;
            return Ok(attempt);
        }
        let experiment = read_experiment(&transaction, request.experiment_id)?;
        ensure_wall_budget(&transaction, experiment.descriptor.run_id, now)?;
        if read_registered_snapshot_set(&transaction, experiment.descriptor.snapshot_id)?.state
            != SnapshotState::Sealed
        {
            return Err(ExperimentError::SnapshotNotUsable(
                experiment.descriptor.snapshot_id,
            ));
        }
        if !matches!(
            experiment.state,
            ExperimentState::Pending | ExperimentState::Failed
        ) {
            return Err(ExperimentError::InvalidExperimentTransition {
                from: experiment.state.as_str(),
                to: ExperimentState::Running.as_str(),
            });
        }
        let ordinal =
            experiment
                .attempt_count
                .checked_add(1)
                .ok_or(ExperimentError::IntegerOverflow {
                    field: "attempt ordinal",
                })?;
        let id = ObjectId::new();
        transaction.execute(
            "INSERT INTO attempts
             (id, experiment_id, ordinal, state, started_at_ns)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                id.to_string(),
                experiment.id.to_string(),
                i64::from(ordinal),
                AttemptState::Running.as_str(),
                now.unix_nanos()
            ],
        )?;
        transaction.execute(
            "UPDATE experiments SET state = ?2, attempt_count = ?3,
             started_at_ns = COALESCE(started_at_ns, ?4), finished_at_ns = NULL
             WHERE id = ?1",
            params![
                experiment.id.to_string(),
                ExperimentState::Running.as_str(),
                i64::from(ordinal),
                now.unix_nanos()
            ],
        )?;
        append_audit(
            &transaction,
            &request.actor,
            "experiment.attempt_started",
            "experiment_attempt",
            id,
            None,
            &experiment.trace_id,
            now,
        )?;
        save_idempotent(
            &transaction,
            "begin_attempt",
            &request.idempotency_key,
            request_hash,
            "experiment_attempt",
            id,
            now,
        )?;
        let attempt = read_attempt(&transaction, id)?;
        transaction.commit()?;
        Ok(attempt)
    }

    /// Atomically commits a verified artifact and evidence, then consumes reserved budget.
    ///
    /// Artifact bytes are verified before the `SQLite` transaction; any verification or
    /// database failure leaves the experiment non-succeeded.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid artifact/evidence identity, state, lineage, or I/O.
    #[allow(clippy::too_many_lines)]
    pub fn commit_result(&self, request: &CommitResult) -> Result<Experiment, ExperimentError> {
        if request.artifact_manifest.experiment_id != request.experiment_id
            || request.artifact_manifest.attempt_id != request.attempt_id
        {
            return Err(ExperimentError::ArtifactIdentityMismatch);
        }
        request.artifact_manifest.verify(&self.artifact_workspace)?;
        request.evidence.verify_hash()?;
        let manifest_hash = request
            .artifact_manifest
            .manifest_hash
            .ok_or(ExperimentError::ArtifactIdentityMismatch)?;
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let experiment = read_experiment(&transaction, request.experiment_id)?;
        let inputs = &request.artifact_manifest.inputs;
        let snapshot =
            read_registered_snapshot_set(&transaction, experiment.descriptor.snapshot_id)?;
        if snapshot.state != SnapshotState::Sealed
            || inputs.snapshot_manifest_hash != snapshot.manifest.manifest_hash
            || inputs.plan_hash != experiment.descriptor.plan_hash
            || inputs.split_plan_hash != experiment.descriptor.split_plan_hash
            || inputs.evaluation_plan_hash != experiment.descriptor.evaluation_plan_hash
            || inputs.simulation_policy_hash != experiment.descriptor.simulation_policy_hash
            || inputs.engine_build_id != experiment.descriptor.engine_build_id
        {
            return Err(ExperimentError::ArtifactLineageMismatch);
        }
        if request.evidence.view != experiment.descriptor.view {
            return Err(ExperimentError::EvidenceViewMismatch);
        }
        let attempt = read_attempt(&transaction, request.attempt_id)?;
        if attempt.experiment_id != experiment.id {
            return Err(ExperimentError::AttemptExperimentMismatch {
                experiment_id: experiment.id,
                attempt_id: attempt.id,
            });
        }
        if experiment.state == ExperimentState::Succeeded
            && attempt.state == AttemptState::Succeeded
            && experiment.artifact_manifest_hash == Some(manifest_hash)
        {
            transaction.commit()?;
            return Ok(experiment);
        }
        if experiment.state != ExperimentState::Running || attempt.state != AttemptState::Running {
            return Err(ExperimentError::InvalidExperimentTransition {
                from: experiment.state.as_str(),
                to: ExperimentState::Succeeded.as_str(),
            });
        }
        let evidence_id = ObjectId::new();
        transaction.execute(
            "INSERT INTO evidence
             (id, experiment_id, run_id, candidate_id, view, bundle_json, evidence_hash,
              healthy, created_at_ns)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 1, ?8)",
            params![
                evidence_id.to_string(),
                experiment.id.to_string(),
                experiment.descriptor.run_id.to_string(),
                experiment.descriptor.candidate_id.to_string(),
                view_name(request.evidence.view),
                serialize(&request.evidence)?,
                request.evidence.evidence_hash.to_string(),
                now.unix_nanos()
            ],
        )?;
        transaction.execute(
            "UPDATE attempts SET state = ?2, finished_at_ns = ?3 WHERE id = ?1",
            params![
                attempt.id.to_string(),
                AttemptState::Succeeded.as_str(),
                now.unix_nanos()
            ],
        )?;
        transaction.execute(
            "UPDATE experiments SET state = ?2, evidence_id = ?3,
             artifact_manifest_hash = ?4, finished_at_ns = ?5 WHERE id = ?1",
            params![
                experiment.id.to_string(),
                ExperimentState::Succeeded.as_str(),
                evidence_id.to_string(),
                manifest_hash.to_string(),
                now.unix_nanos()
            ],
        )?;
        consume_budget(
            &transaction,
            experiment.descriptor.run_id,
            experiment.reserved_budget,
        )?;
        update_candidate_after_evidence(
            &transaction,
            experiment.descriptor.candidate_id,
            experiment.descriptor.view,
        )?;
        append_audit(
            &transaction,
            &request.actor,
            "experiment.succeeded",
            "experiment",
            experiment.id,
            Some(&request.evidence.evidence_hash.to_string()),
            &experiment.trace_id,
            now,
        )?;
        let committed = read_experiment(&transaction, experiment.id)?;
        transaction.commit()?;
        Ok(committed)
    }

    /// Idempotently records a failed attempt; retryable failures return the experiment to pending.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid state/lineage, missing objects, or idempotency conflicts.
    pub fn fail_attempt(
        &self,
        request: &FailAttempt,
    ) -> Result<ExperimentAttempt, ExperimentError> {
        let request_hash = hash_canonical_json(request)?;
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(id) = find_idempotent(
            &transaction,
            "fail_attempt",
            &request.idempotency_key,
            request_hash,
        )? {
            let attempt = read_attempt(&transaction, id)?;
            transaction.commit()?;
            return Ok(attempt);
        }
        let experiment = read_experiment(&transaction, request.experiment_id)?;
        let attempt = read_attempt(&transaction, request.attempt_id)?;
        if attempt.experiment_id != experiment.id {
            return Err(ExperimentError::AttemptExperimentMismatch {
                experiment_id: experiment.id,
                attempt_id: attempt.id,
            });
        }
        if experiment.state != ExperimentState::Running || attempt.state != AttemptState::Running {
            return Err(ExperimentError::InvalidExperimentTransition {
                from: experiment.state.as_str(),
                to: ExperimentState::Failed.as_str(),
            });
        }
        transaction.execute(
            "UPDATE attempts SET state = ?2, failure_code = ?3, finished_at_ns = ?4
             WHERE id = ?1",
            params![
                attempt.id.to_string(),
                AttemptState::Failed.as_str(),
                request.failure_code,
                now.unix_nanos()
            ],
        )?;
        let next_state = if request.retryable {
            ExperimentState::Pending
        } else {
            release_budget(
                &transaction,
                experiment.descriptor.run_id,
                experiment.reserved_budget,
            )?;
            ExperimentState::Failed
        };
        transaction.execute(
            "UPDATE experiments SET state = ?2, finished_at_ns = ?3 WHERE id = ?1",
            params![
                experiment.id.to_string(),
                next_state.as_str(),
                (!request.retryable).then_some(now.unix_nanos())
            ],
        )?;
        append_audit(
            &transaction,
            &request.actor,
            "experiment.attempt_failed",
            "experiment_attempt",
            attempt.id,
            Some(&request.failure_code),
            &experiment.trace_id,
            now,
        )?;
        save_idempotent(
            &transaction,
            "fail_attempt",
            &request.idempotency_key,
            request_hash,
            "experiment_attempt",
            attempt.id,
            now,
        )?;
        let failed = read_attempt(&transaction, attempt.id)?;
        transaction.commit()?;
        Ok(failed)
    }

    /// Idempotently cancels a pending/running experiment and releases its reservation.
    ///
    /// # Errors
    ///
    /// Returns an error for terminal states, missing objects, or idempotency conflicts.
    pub fn cancel_experiment(
        &self,
        request: &CancelExperiment,
    ) -> Result<Experiment, ExperimentError> {
        let request_hash = hash_canonical_json(request)?;
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(id) = find_idempotent(
            &transaction,
            "cancel_experiment",
            &request.idempotency_key,
            request_hash,
        )? {
            let experiment = read_experiment(&transaction, id)?;
            transaction.commit()?;
            return Ok(experiment);
        }
        let experiment = read_experiment(&transaction, request.experiment_id)?;
        if !matches!(
            experiment.state,
            ExperimentState::Pending | ExperimentState::Running
        ) {
            return Err(ExperimentError::InvalidExperimentTransition {
                from: experiment.state.as_str(),
                to: ExperimentState::Cancelled.as_str(),
            });
        }
        transaction.execute(
            "UPDATE attempts SET state = ?2, finished_at_ns = ?3
             WHERE experiment_id = ?1 AND state = 'running'",
            params![
                experiment.id.to_string(),
                AttemptState::Cancelled.as_str(),
                now.unix_nanos()
            ],
        )?;
        transaction.execute(
            "UPDATE experiments SET state = ?2, finished_at_ns = ?3 WHERE id = ?1",
            params![
                experiment.id.to_string(),
                ExperimentState::Cancelled.as_str(),
                now.unix_nanos()
            ],
        )?;
        release_budget(
            &transaction,
            experiment.descriptor.run_id,
            experiment.reserved_budget,
        )?;
        append_audit(
            &transaction,
            &request.actor,
            "experiment.cancelled",
            "experiment",
            experiment.id,
            Some(&request.reason),
            &experiment.trace_id,
            now,
        )?;
        save_idempotent(
            &transaction,
            "cancel_experiment",
            &request.idempotency_key,
            request_hash,
            "experiment",
            experiment.id,
            now,
        )?;
        let cancelled = read_experiment(&transaction, experiment.id)?;
        transaction.commit()?;
        Ok(cancelled)
    }

    /// Reads executor-produced evidence.
    ///
    /// # Errors
    ///
    /// Returns an error when it is missing or corrupt.
    pub fn get_evidence(&self, id: ObjectId) -> Result<EvidenceRecord, ExperimentError> {
        read_evidence(&self.connection()?, id)
    }

    /// Lists executor Evidence for one run in creation order.
    ///
    /// # Errors
    ///
    /// Returns an error for database, hash, or persisted identity failures.
    pub fn evidence_for_run(
        &self,
        run_id: ObjectId,
    ) -> Result<Vec<EvidenceRecord>, ExperimentError> {
        let connection = self.connection()?;
        let ids = query_ids(
            &connection,
            "SELECT id FROM evidence WHERE run_id = ?1 ORDER BY created_at_ns, id",
            run_id,
        )?;
        ids.into_iter()
            .map(|id| read_evidence(&connection, id))
            .collect()
    }

    /// Lists evidence-backed decisions for one run in creation order.
    ///
    /// # Errors
    ///
    /// Returns an error for database or persisted identity failures.
    pub fn decisions_for_run(&self, run_id: ObjectId) -> Result<Vec<Decision>, ExperimentError> {
        let connection = self.connection()?;
        let ids = query_ids(
            &connection,
            "SELECT id FROM decisions WHERE run_id = ?1 ORDER BY created_at_ns, id",
            run_id,
        )?;
        ids.into_iter()
            .map(|id| read_decision(&connection, id))
            .collect()
    }

    /// Idempotently appends an evidence-backed decision and updates candidate projection.
    ///
    /// # Errors
    ///
    /// Returns an error when evidence is missing, unhealthy, not produced by a succeeded
    /// experiment for the same run/candidate, when idempotency/lineage validation fails, or when
    /// a caller tries to bypass the governed promotion API.
    pub fn append_decision(&self, request: &Decision) -> Result<Decision, ExperimentError> {
        if request.action == DecisionAction::RequestPromotion {
            return Err(ExperimentError::PromotionAuthorizationRequired);
        }
        self.append_decision_inner(request, None)
    }

    /// Atomically appends a policy-authorized promotion Decision and immutable Factor Version.
    ///
    /// The current Run promotion state is re-hashed under the same `SQLite` `IMMEDIATE`
    /// transaction. A stale frontier can therefore never race a new/invalidated Evidence fact.
    /// This trusted method is intentionally not bound by the CLI or Python low-level API.
    ///
    /// # Errors
    ///
    /// Returns an error for malformed/stale authorization, a candidate outside the authorized
    /// frontier, invalid Evidence, or any normal Decision/lineage failure.
    pub fn append_promotion_decision(
        &self,
        request: &Decision,
        authorization: &PromotionAuthorization,
    ) -> Result<Decision, ExperimentError> {
        if request.action != DecisionAction::RequestPromotion {
            return Err(ExperimentError::InvalidPromotionAuthorization);
        }
        self.append_decision_inner(request, Some(authorization))
    }

    #[allow(clippy::too_many_lines)]
    fn append_decision_inner(
        &self,
        request: &Decision,
        authorization: Option<&PromotionAuthorization>,
    ) -> Result<Decision, ExperimentError> {
        if request.id.is_some() || request.created_at.is_some() {
            return Err(ExperimentError::CallerSuppliedIdentity);
        }
        if request.evidence_refs.is_empty() {
            return Err(ExperimentError::EmptyEvidenceReferences);
        }
        let request_hash = hash_canonical_json(request)?;
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(id) = find_idempotent(
            &transaction,
            "append_decision",
            &request.idempotency_key,
            request_hash,
        )? {
            let decision = read_decision(&transaction, id)?;
            transaction.commit()?;
            return Ok(decision);
        }
        let run = read_run(&transaction, request.run_id)?;
        if run.state != ResearchRunState::Running {
            return Err(ExperimentError::RunNotRunning(run.id));
        }
        let candidate = read_candidate(&transaction, request.candidate_id)?;
        if candidate.run_id != request.run_id {
            return Err(ExperimentError::CandidateRunMismatch {
                run_id: request.run_id,
                candidate_id: candidate.id,
            });
        }
        if request.action == DecisionAction::RequestPromotion
            && candidate.state == CandidateState::Promoted
        {
            return Err(ExperimentError::CandidateAlreadyPromoted(candidate.id));
        }
        for evidence_id in &request.evidence_refs {
            if !valid_decision_evidence(
                &transaction,
                *evidence_id,
                request.run_id,
                request.candidate_id,
            )? {
                return Err(ExperimentError::InvalidEvidenceReference {
                    evidence_id: *evidence_id,
                });
            }
        }
        if request.action == DecisionAction::RequestPromotion
            && !has_passing_selection_evidence(
                &transaction,
                &request.evidence_refs,
                request.run_id,
                request.candidate_id,
            )?
        {
            return Err(ExperimentError::PromotionSelectionEvidenceRequired);
        }
        if request.action == DecisionAction::RequestPromotion {
            let authorization =
                authorization.ok_or(ExperimentError::PromotionAuthorizationRequired)?;
            let mut canonical_frontier = authorization.frontier.clone();
            canonical_frontier.sort();
            canonical_frontier.dedup();
            if authorization.run_id != request.run_id
                || authorization.candidate_id != request.candidate_id
                || authorization.policy_version != PROMOTION_POLICY_VERSION
                || authorization.frontier != canonical_frontier
            {
                return Err(ExperimentError::InvalidPromotionAuthorization);
            }
            if !authorization.frontier.contains(&request.candidate_id) {
                return Err(ExperimentError::CandidateNotOnAuthorizedFrontier(
                    request.candidate_id,
                ));
            }
            if promotion_state_hash(&transaction, request.run_id)? != authorization.state_hash {
                return Err(ExperimentError::PromotionStateChanged);
            }
        }
        let id = ObjectId::new();
        transaction.execute(
            "INSERT INTO decisions
             (id, run_id, candidate_id, action, reasoning_summary, next_hypothesis_delta,
              confidence, actor, trace_id, created_at_ns)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                id.to_string(),
                request.run_id.to_string(),
                request.candidate_id.to_string(),
                request.action.as_str(),
                request.reasoning_summary,
                request.next_hypothesis_delta,
                request.confidence.as_str(),
                request.actor,
                request.trace_id,
                now.unix_nanos()
            ],
        )?;
        for evidence_id in &request.evidence_refs {
            transaction.execute(
                "INSERT INTO decision_evidence (decision_id, evidence_id) VALUES (?1, ?2)",
                params![id.to_string(), evidence_id.to_string()],
            )?;
        }
        match request.action {
            DecisionAction::Reject => {
                transaction.execute(
                    "UPDATE candidates SET state = ?2 WHERE id = ?1",
                    params![
                        request.candidate_id.to_string(),
                        CandidateState::Rejected.as_str()
                    ],
                )?;
            }
            DecisionAction::RequestPromotion => {
                let factor_version_id = register_factor_version_promotion(
                    &transaction,
                    &candidate,
                    id,
                    &request.evidence_refs,
                    now,
                )?;
                transaction.execute(
                    "UPDATE candidates SET state = ?2 WHERE id = ?1",
                    params![
                        request.candidate_id.to_string(),
                        CandidateState::Promoted.as_str()
                    ],
                )?;
                append_audit(
                    &transaction,
                    &request.actor,
                    "factor_version.activated",
                    "factor_version",
                    factor_version_id,
                    Some(&candidate.plan_hash.to_string()),
                    &request.trace_id,
                    now,
                )?;
            }
            DecisionAction::Refine | DecisionAction::RequestSelection | DecisionAction::Stop => {}
        }
        append_audit(
            &transaction,
            &request.actor,
            "candidate.decision_appended",
            "decision",
            id,
            Some(request.action.as_str()),
            &request.trace_id,
            now,
        )?;
        save_idempotent(
            &transaction,
            "append_decision",
            &request.idempotency_key,
            request_hash,
            "decision",
            id,
            now,
        )?;
        let decision = read_decision(&transaction, id)?;
        transaction.commit()?;
        Ok(decision)
    }

    /// Marks every evidence item derived from an invalid snapshot unhealthy.
    ///
    /// Repeated calls are safe: only currently healthy evidence is changed.
    ///
    /// # Errors
    ///
    /// Returns an error for database or identity failures.
    #[allow(clippy::too_many_lines)]
    pub fn invalidate_snapshot(
        &self,
        snapshot_id: ObjectId,
        reason: &str,
        actor: &str,
        trace_id: &str,
    ) -> Result<u64, ExperimentError> {
        let now = now_timestamp()?;
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let snapshot = read_registered_snapshot(&transaction, snapshot_id)?;
        if snapshot.state == SnapshotState::Sealed {
            transaction.execute(
                "UPDATE data_snapshots
                 SET state = ?2, health_reason = ?3, updated_at_ns = ?4 WHERE id = ?1",
                params![
                    snapshot_id.to_string(),
                    snapshot_state_str(SnapshotState::Invalid),
                    reason,
                    now.unix_nanos()
                ],
            )?;
            append_audit(
                &transaction,
                actor,
                "data_snapshot.invalidated",
                "data_snapshot",
                snapshot_id,
                Some(reason),
                trace_id,
                now,
            )?;
        } else if snapshot.state != SnapshotState::Invalid {
            return Err(ExperimentError::SnapshotNotUsable(snapshot_id));
        }
        let snapshot_set_ids = {
            let mut statement = transaction.prepare(
                "SELECT s.id FROM data_snapshot_sets s
                 JOIN data_snapshot_set_members m ON m.snapshot_set_id = s.id
                 WHERE m.snapshot_id = ?1 AND s.state = 'sealed'",
            )?;
            statement
                .query_map([snapshot_id.to_string()], |row| row.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?
        };
        for raw_id in snapshot_set_ids {
            let snapshot_set_id = object_id(raw_id, "data snapshot set")?;
            transaction.execute(
                "UPDATE data_snapshot_sets
                 SET state = ?2, health_reason = ?3, updated_at_ns = ?4 WHERE id = ?1",
                params![
                    snapshot_set_id.to_string(),
                    snapshot_state_str(SnapshotState::Invalid),
                    reason,
                    now.unix_nanos()
                ],
            )?;
            append_audit(
                &transaction,
                actor,
                "data_snapshot_set.invalidated",
                "data_snapshot_set",
                snapshot_set_id,
                Some(reason),
                trace_id,
                now,
            )?;
        }
        let ids = {
            let mut statement = transaction.prepare(
                "SELECT e.id FROM evidence e
                 JOIN experiments x ON x.id = e.experiment_id
                 JOIN data_snapshot_set_members m ON m.snapshot_set_id = x.snapshot_id
                 WHERE m.snapshot_id = ?1 AND e.healthy = 1",
            )?;
            statement
                .query_map([snapshot_id.to_string()], |row| row.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?
        };
        for raw_id in &ids {
            let evidence_id = object_id(raw_id.clone(), "evidence")?;
            transaction.execute(
                "UPDATE evidence SET healthy = 0, health_reason = ?2 WHERE id = ?1",
                params![evidence_id.to_string(), reason],
            )?;
            transaction.execute(
                "INSERT OR IGNORE INTO snapshot_impacts
                 (snapshot_id, evidence_id, reason, occurred_at_ns) VALUES (?1, ?2, ?3, ?4)",
                params![
                    snapshot_id.to_string(),
                    evidence_id.to_string(),
                    reason,
                    now.unix_nanos()
                ],
            )?;
            append_audit(
                &transaction,
                actor,
                "evidence.snapshot_invalidated",
                "evidence",
                evidence_id,
                Some(reason),
                trace_id,
                now,
            )?;
        }
        let factor_version_ids = {
            let mut statement = transaction.prepare(
                "SELECT DISTINCT f.id FROM factor_versions f
                 JOIN factor_version_promotions p ON p.factor_version_id = f.id
                 JOIN data_snapshot_set_members m ON m.snapshot_set_id = p.snapshot_id
                 WHERE m.snapshot_id = ?1 AND f.healthy = 1",
            )?;
            statement
                .query_map([snapshot_id.to_string()], |row| row.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?
        };
        for raw_id in factor_version_ids {
            let factor_version_id = object_id(raw_id, "factor version")?;
            transaction.execute(
                "UPDATE factor_versions
                 SET healthy = 0, health_reason = ?2, updated_at_ns = ?3 WHERE id = ?1",
                params![factor_version_id.to_string(), reason, now.unix_nanos()],
            )?;
            append_audit(
                &transaction,
                actor,
                "factor_version.snapshot_invalidated",
                "factor_version",
                factor_version_id,
                Some(reason),
                trace_id,
                now,
            )?;
        }
        transaction.commit()?;
        u64::try_from(ids.len()).map_err(|_| ExperimentError::IntegerOverflow {
            field: "invalidated evidence count",
        })
    }

    /// Returns append-only audit events in sequence order.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid limits, database failures, or corrupt identities.
    pub fn audit_events(&self, limit: u32) -> Result<Vec<AuditEvent>, ExperimentError> {
        let connection = self.connection()?;
        let mut statement = connection.prepare(
            "SELECT sequence, event_id, actor, action, object_type, object_id,
                    reason, occurred_at_ns, trace_id
             FROM audit_events ORDER BY sequence ASC LIMIT ?1",
        )?;
        let rows = statement
            .query_map([i64::from(limit)], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, Option<String>>(6)?,
                    row.get::<_, i64>(7)?,
                    row.get::<_, String>(8)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|row| {
                Ok(AuditEvent {
                    sequence: from_sql(row.0, "audit sequence")?,
                    event_id: object_id(row.1, "audit event")?,
                    actor: row.2,
                    action: row.3,
                    object_type: row.4,
                    object_id: object_id(row.5, "audited object")?,
                    reason: row.6,
                    occurred_at: timestamp(row.7),
                    trace_id: row.8,
                })
            })
            .collect()
    }

    /// Returns the complete append-only audit trail reachable from one Research Run.
    ///
    /// Shared Snapshot registration events are included when the run references the registered
    /// Snapshot Set or one of its member Snapshots. Events from unrelated runs are excluded.
    ///
    /// # Errors
    ///
    /// Returns an error for database failures or corrupt persisted identities.
    pub fn audit_events_for_run(
        &self,
        run_id: ObjectId,
    ) -> Result<Vec<AuditEvent>, ExperimentError> {
        let connection = self.connection()?;
        let run = read_run(&connection, run_id)?;
        let mut object_ids = BTreeSet::from([run.id, run.snapshot_id]);
        for sql in [
            "SELECT id FROM candidates WHERE run_id = ?1",
            "SELECT id FROM experiments WHERE run_id = ?1",
            "SELECT id FROM evidence WHERE run_id = ?1",
            "SELECT id FROM decisions WHERE run_id = ?1",
            "SELECT id FROM mining_studies WHERE run_id = ?1",
            "SELECT a.id FROM attempts a JOIN experiments e ON e.id = a.experiment_id
             WHERE e.run_id = ?1",
            "SELECT factor_version_id AS id FROM factor_version_promotions WHERE run_id = ?1",
        ] {
            object_ids.extend(query_ids(&connection, sql, run.id)?);
        }
        let mut member_statement = connection.prepare(
            "SELECT snapshot_id FROM data_snapshot_set_members WHERE snapshot_set_id = ?1",
        )?;
        let member_ids = member_statement
            .query_map([run.snapshot_id.to_string()], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        for id in member_ids {
            object_ids.insert(object_id(id, "snapshot set member ID")?);
        }
        drop(member_statement);
        drop(connection);
        Ok(self
            .audit_events(u32::MAX)?
            .into_iter()
            .filter(|event| object_ids.contains(&event.object_id))
            .collect())
    }
}

fn migrate_budget_schema(connection: &Connection) -> Result<(), ExperimentError> {
    for (column, definition) in [
        (
            "total_candidates",
            "INTEGER NOT NULL DEFAULT 9223372036854775807",
        ),
        (
            "total_wall_seconds",
            "INTEGER NOT NULL DEFAULT 9223372036854775807",
        ),
        ("consumed_candidates", "INTEGER NOT NULL DEFAULT 0"),
    ] {
        let exists = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('budgets') WHERE name = ?1)",
            [column],
            |row| row.get::<_, bool>(0),
        )?;
        if !exists {
            connection.execute_batch(&format!(
                "ALTER TABLE budgets ADD COLUMN {column} {definition};"
            ))?;
        }
    }
    Ok(())
}

fn now_timestamp() -> Result<TimestampNs, ExperimentError> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ExperimentError::IntegerOverflow { field: "timestamp" })?
        .as_nanos();
    Ok(TimestampNs::from_unix_nanos(i64::try_from(nanos).map_err(
        |_| ExperimentError::IntegerOverflow { field: "timestamp" },
    )?))
}

fn valid_run_transition(from: ResearchRunState, to: ResearchRunState) -> bool {
    matches!(
        (from, to),
        (
            ResearchRunState::Running,
            ResearchRunState::AwaitingApproval
                | ResearchRunState::Paused
                | ResearchRunState::Completed
                | ResearchRunState::BudgetExhausted
                | ResearchRunState::Cancelling
                | ResearchRunState::Failed
        ) | (
            ResearchRunState::AwaitingApproval | ResearchRunState::Paused,
            ResearchRunState::Running | ResearchRunState::Cancelling | ResearchRunState::Failed
        ) | (
            ResearchRunState::Cancelling,
            ResearchRunState::Cancelled | ResearchRunState::Failed
        )
    )
}

const fn valid_factor_version_transition(from: FactorVersionState, to: FactorVersionState) -> bool {
    matches!(
        (from, to),
        (FactorVersionState::Active, FactorVersionState::Deprecated)
            | (FactorVersionState::Deprecated, FactorVersionState::Archived)
    )
}

const fn snapshot_state_str(state: SnapshotState) -> &'static str {
    match state {
        SnapshotState::Draft => "draft",
        SnapshotState::Validating => "validating",
        SnapshotState::Sealed => "sealed",
        SnapshotState::Invalid => "invalid",
        SnapshotState::Archived => "archived",
    }
}

fn parse_snapshot_state(value: &str) -> Option<SnapshotState> {
    Some(match value {
        "draft" => SnapshotState::Draft,
        "validating" => SnapshotState::Validating,
        "sealed" => SnapshotState::Sealed,
        "invalid" => SnapshotState::Invalid,
        "archived" => SnapshotState::Archived,
        _ => return None,
    })
}

fn snapshot_set_hash(manifest: &DataSnapshotSetManifest) -> Result<ContentHash, ExperimentError> {
    Ok(manifest.computed_hash()?)
}

fn validate_snapshot_set_shape(manifest: &DataSnapshotSetManifest) -> Result<(), ExperimentError> {
    if manifest.schema_version != "1.0" {
        return Err(ExperimentError::UnsupportedSnapshotSetVersion(
            manifest.schema_version.clone(),
        ));
    }
    if manifest.members.is_empty()
        || manifest
            .members
            .windows(2)
            .any(|pair| pair[0].dataset_ref >= pair[1].dataset_ref)
        || manifest
            .members
            .iter()
            .map(|member| member.snapshot_id)
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != manifest.members.len()
    {
        return Err(ExperimentError::InvalidSnapshotSet);
    }
    Ok(())
}

fn object_id(value: String, kind: &'static str) -> Result<ObjectId, ExperimentError> {
    ObjectId::from_str(&value).map_err(|_| ExperimentError::CorruptIdentity { kind, value })
}

fn query_ids(
    connection: &Connection,
    query: &str,
    run_id: ObjectId,
) -> Result<Vec<ObjectId>, ExperimentError> {
    let mut statement = connection.prepare(query)?;
    statement
        .query_map([run_id.to_string()], |row| row.get::<_, String>(0))?
        .map(|result| {
            result
                .map_err(ExperimentError::from)
                .and_then(|value| object_id(value, "listed object"))
        })
        .collect()
}

fn content_hash(value: String, kind: &'static str) -> Result<ContentHash, ExperimentError> {
    ContentHash::from_str(&value).map_err(|_| ExperimentError::CorruptIdentity { kind, value })
}

fn timestamp(value: i64) -> TimestampNs {
    TimestampNs::from_unix_nanos(value)
}

fn optional_timestamp(value: Option<i64>) -> Option<TimestampNs> {
    value.map(TimestampNs::from_unix_nanos)
}

fn to_sql(value: u64, field: &'static str) -> Result<i64, ExperimentError> {
    i64::try_from(value).map_err(|_| ExperimentError::IntegerOverflow { field })
}

fn from_sql(value: i64, field: &'static str) -> Result<u64, ExperimentError> {
    u64::try_from(value).map_err(|_| ExperimentError::IntegerOverflow { field })
}

fn insert_budget(
    transaction: &Transaction<'_>,
    run_id: ObjectId,
    budget: RunBudget,
) -> Result<(), ExperimentError> {
    transaction.execute(
        "INSERT INTO budgets
         (run_id, total_experiments, total_candidates, total_scan_bytes,
          total_cpu_seconds, total_wall_seconds)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            run_id.to_string(),
            to_sql(budget.experiments, "budget.experiments")?,
            to_sql(budget.candidates, "budget.candidates")?,
            to_sql(budget.scan_bytes, "budget.scan_bytes")?,
            to_sql(budget.cpu_seconds, "budget.cpu_seconds")?,
            to_sql(budget.wall_seconds, "budget.wall_seconds")?
        ],
    )?;
    Ok(())
}

fn read_run(connection: &Connection, id: ObjectId) -> Result<ResearchRun, ExperimentError> {
    let row = connection
        .query_row(
            "SELECT objective_hash, policy_hash, snapshot_id, state, created_at_ns, updated_at_ns
             FROM research_runs WHERE id = ?1",
            [id.to_string()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, i64>(5)?,
                ))
            },
        )
        .optional()?
        .ok_or(ExperimentError::NotFound {
            object_type: "research_run",
            id,
        })?;
    Ok(ResearchRun {
        id,
        objective_hash: content_hash(row.0, "objective hash")?,
        policy_hash: content_hash(row.1, "policy hash")?,
        snapshot_id: object_id(row.2, "snapshot")?,
        state: ResearchRunState::parse(&row.3).ok_or(ExperimentError::CorruptIdentity {
            kind: "research run state",
            value: row.3,
        })?,
        created_at: timestamp(row.4),
        updated_at: timestamp(row.5),
    })
}

fn read_registered_snapshot(
    connection: &Connection,
    id: ObjectId,
) -> Result<RegisteredDataSnapshot, ExperimentError> {
    type SnapshotRow = (String, String, String, Option<String>, i64, i64);
    let row = connection
        .query_row(
            "SELECT manifest_hash, manifest_json, state, health_reason,
                    registered_at_ns, updated_at_ns
             FROM data_snapshots WHERE id = ?1",
            [id.to_string()],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()?
        .ok_or(ExperimentError::NotFound {
            object_type: "data_snapshot",
            id,
        })?;
    let row: SnapshotRow = row;
    let manifest: DataSnapshotManifest = serde_json::from_str(&row.1)?;
    manifest.verify_hash()?;
    if manifest.snapshot_id != id
        || manifest.manifest_hash != Some(content_hash(row.0, "snapshot manifest hash")?)
    {
        return Err(ExperimentError::SnapshotIdentityConflict(id));
    }
    Ok(RegisteredDataSnapshot {
        manifest,
        state: parse_snapshot_state(&row.2).ok_or(ExperimentError::CorruptIdentity {
            kind: "data snapshot state",
            value: row.2,
        })?,
        health_reason: row.3,
        registered_at: timestamp(row.4),
        updated_at: timestamp(row.5),
    })
}

fn read_registered_snapshot_set(
    connection: &Connection,
    id: ObjectId,
) -> Result<RegisteredDataSnapshotSet, ExperimentError> {
    type SnapshotSetRow = (String, String, String, Option<String>, i64, i64);
    let row = connection
        .query_row(
            "SELECT manifest_hash, manifest_json, state, health_reason,
                    registered_at_ns, updated_at_ns
             FROM data_snapshot_sets WHERE id = ?1",
            [id.to_string()],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()?
        .ok_or(ExperimentError::NotFound {
            object_type: "data_snapshot_set",
            id,
        })?;
    let row: SnapshotSetRow = row;
    let manifest: DataSnapshotSetManifest = serde_json::from_str(&row.1)?;
    validate_snapshot_set_shape(&manifest)?;
    let computed = snapshot_set_hash(&manifest)?;
    if manifest.snapshot_id != id
        || manifest.manifest_hash != computed
        || computed != content_hash(row.0, "snapshot set manifest hash")?
    {
        return Err(ExperimentError::SnapshotIdentityConflict(id));
    }
    let mut statement = connection.prepare(
        "SELECT dataset_ref, snapshot_id, manifest_hash
         FROM data_snapshot_set_members WHERE snapshot_set_id = ?1 ORDER BY dataset_ref",
    )?;
    let members = statement
        .query_map([id.to_string()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?
        .map(|row| {
            let row = row?;
            Ok(DataSnapshotSetMember {
                dataset_ref: row.0,
                snapshot_id: object_id(row.1, "snapshot set member")?,
                manifest_hash: content_hash(row.2, "snapshot set member hash")?,
            })
        })
        .collect::<Result<Vec<_>, ExperimentError>>()?;
    if members != manifest.members {
        return Err(ExperimentError::SnapshotIdentityConflict(id));
    }
    Ok(RegisteredDataSnapshotSet {
        manifest,
        state: parse_snapshot_state(&row.2).ok_or(ExperimentError::CorruptIdentity {
            kind: "data snapshot set state",
            value: row.2,
        })?,
        health_reason: row.3,
        registered_at: timestamp(row.4),
        updated_at: timestamp(row.5),
    })
}

fn read_budget(connection: &Connection, run_id: ObjectId) -> Result<BudgetState, ExperimentError> {
    read_budget_at(connection, run_id, now_timestamp()?)
}

fn read_budget_at(
    connection: &Connection,
    run_id: ObjectId,
    now: TimestampNs,
) -> Result<BudgetState, ExperimentError> {
    let values = connection
        .query_row(
            "SELECT b.total_experiments, b.total_candidates, b.total_scan_bytes,
                    b.total_cpu_seconds, b.total_wall_seconds,
                    b.reserved_experiments, b.reserved_scan_bytes, b.reserved_cpu_seconds,
                    b.consumed_experiments, b.consumed_candidates,
                    b.consumed_scan_bytes, b.consumed_cpu_seconds, r.created_at_ns
             FROM budgets b JOIN research_runs r ON r.id = b.run_id WHERE b.run_id = ?1",
            [run_id.to_string()],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, i64>(6)?,
                    row.get::<_, i64>(7)?,
                    row.get::<_, i64>(8)?,
                    row.get::<_, i64>(9)?,
                    row.get::<_, i64>(10)?,
                    row.get::<_, i64>(11)?,
                    row.get::<_, i64>(12)?,
                ))
            },
        )
        .optional()?
        .ok_or(ExperimentError::NotFound {
            object_type: "budget",
            id: run_id,
        })?;
    let elapsed_ns = now.unix_nanos().saturating_sub(values.12).max(0);
    let elapsed_wall_seconds = from_sql(elapsed_ns / 1_000_000_000, "elapsed wall seconds")?;
    Ok(BudgetState {
        total: RunBudget {
            experiments: from_sql(values.0, "total_experiments")?,
            candidates: from_sql(values.1, "total_candidates")?,
            scan_bytes: from_sql(values.2, "total_scan_bytes")?,
            cpu_seconds: from_sql(values.3, "total_cpu_seconds")?,
            wall_seconds: from_sql(values.4, "total_wall_seconds")?,
        },
        reserved: BudgetAmounts {
            experiments: from_sql(values.5, "reserved_experiments")?,
            scan_bytes: from_sql(values.6, "reserved_scan_bytes")?,
            cpu_seconds: from_sql(values.7, "reserved_cpu_seconds")?,
        },
        consumed: RunBudget {
            experiments: from_sql(values.8, "consumed_experiments")?,
            candidates: from_sql(values.9, "consumed_candidates")?,
            scan_bytes: from_sql(values.10, "consumed_scan_bytes")?,
            cpu_seconds: from_sql(values.11, "consumed_cpu_seconds")?,
            wall_seconds: elapsed_wall_seconds,
        },
    })
}

fn read_candidate(connection: &Connection, id: ObjectId) -> Result<Candidate, ExperimentError> {
    let row = connection
        .query_row(
            "SELECT run_id, factor_spec_hash, family_fingerprint, plan_hash, state, created_at_ns
             FROM candidates WHERE id = ?1",
            [id.to_string()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, i64>(5)?,
                ))
            },
        )
        .optional()?
        .ok_or(ExperimentError::NotFound {
            object_type: "candidate",
            id,
        })?;
    Ok(Candidate {
        id,
        run_id: object_id(row.0, "run")?,
        factor_spec_hash: content_hash(row.1, "factor spec hash")?,
        family_fingerprint: content_hash(row.2, "family fingerprint")?,
        plan_hash: content_hash(row.3, "plan hash")?,
        state: CandidateState::parse(&row.4).ok_or(ExperimentError::CorruptIdentity {
            kind: "candidate state",
            value: row.4,
        })?,
        created_at: timestamp(row.5),
    })
}

fn read_factor_version(
    connection: &Connection,
    id: ObjectId,
) -> Result<FactorVersion, ExperimentError> {
    type FactorVersionRow = (
        String,
        String,
        String,
        String,
        bool,
        Option<String>,
        i64,
        i64,
    );
    type PromotionRow = (String, String, String, String, String, i64);
    let row = connection
        .query_row(
            "SELECT version_hash, factor_spec_hash, plan_hash, state, healthy, health_reason,
                    created_at_ns, updated_at_ns
             FROM factor_versions WHERE id = ?1",
            [id.to_string()],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                ))
            },
        )
        .optional()?
        .ok_or(ExperimentError::NotFound {
            object_type: "factor_version",
            id,
        })?;
    let row: FactorVersionRow = row;
    let mut statement = connection.prepare(
        "SELECT run_id, candidate_id, decision_id, snapshot_id, evidence_lineage_json,
                created_at_ns
         FROM factor_version_promotions WHERE factor_version_id = ?1
         ORDER BY created_at_ns, candidate_id",
    )?;
    let rows = statement
        .query_map([id.to_string()], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
            ))
        })?
        .collect::<Result<Vec<PromotionRow>, _>>()?;
    let promotions = rows
        .into_iter()
        .map(|item| {
            Ok(FactorVersionPromotion {
                run_id: object_id(item.0, "factor version run")?,
                candidate_id: object_id(item.1, "factor version candidate")?,
                decision_id: object_id(item.2, "factor version decision")?,
                snapshot_id: object_id(item.3, "factor version snapshot")?,
                evidence: serde_json::from_str(&item.4)?,
                created_at: timestamp(item.5),
            })
        })
        .collect::<Result<Vec<_>, ExperimentError>>()?;
    Ok(FactorVersion {
        id,
        version_hash: content_hash(row.0, "factor version hash")?,
        factor_spec_hash: content_hash(row.1, "factor version spec hash")?,
        plan_hash: content_hash(row.2, "factor version plan hash")?,
        state: FactorVersionState::parse(&row.3).ok_or(ExperimentError::CorruptIdentity {
            kind: "factor version state",
            value: row.3,
        })?,
        healthy: row.4,
        health_reason: row.5,
        promotions,
        created_at: timestamp(row.6),
        updated_at: timestamp(row.7),
    })
}

fn insert_mining_trial(
    transaction: &Transaction<'_>,
    study_id: ObjectId,
    trial: &fh_mining::SearchTrial,
    now: TimestampNs,
) -> Result<(), ExperimentError> {
    transaction.execute(
        "INSERT INTO mining_trials
         (study_id, trial_id, factor_spec_hash, rung, resource, trial_json, state,
          created_at_ns, updated_at_ns)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8)",
        params![
            study_id.to_string(),
            trial.trial_id.to_string(),
            trial.factor_spec_hash.to_string(),
            i64::from(trial.rung),
            i64::from(trial.resource),
            serialize(trial)?,
            MiningTrialState::Planned.as_str(),
            now.unix_nanos()
        ],
    )?;
    Ok(())
}

fn read_mining_study(
    connection: &Connection,
    id: ObjectId,
) -> Result<MiningStudy, ExperimentError> {
    type MiningStudyRow = (
        String,
        String,
        String,
        String,
        String,
        String,
        i64,
        i64,
        i64,
    );
    let row: MiningStudyRow = connection
        .query_row(
            "SELECT run_id, plan_hash, family_fingerprint, search_plan_json,
                    objective_metric_id, state, current_rung, created_at_ns, updated_at_ns
             FROM mining_studies WHERE id = ?1",
            [id.to_string()],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                    row.get(8)?,
                ))
            },
        )
        .optional()?
        .ok_or(ExperimentError::NotFound {
            object_type: "mining_study",
            id,
        })?;
    Ok(MiningStudy {
        id,
        run_id: object_id(row.0, "run")?,
        plan_hash: content_hash(row.1, "mining plan")?,
        family_fingerprint: content_hash(row.2, "mining family")?,
        search_plan: serde_json::from_str(&row.3)?,
        objective_metric_id: row.4,
        state: MiningStudyState::parse(&row.5).ok_or(ExperimentError::CorruptIdentity {
            kind: "mining study state",
            value: row.5,
        })?,
        current_rung: u32::try_from(row.6).map_err(|_| ExperimentError::IntegerOverflow {
            field: "mining current rung",
        })?,
        created_at: timestamp(row.7),
        updated_at: timestamp(row.8),
    })
}

fn read_mining_trial(
    connection: &Connection,
    study_id: ObjectId,
    trial_id: ContentHash,
) -> Result<MiningTrial, ExperimentError> {
    type MiningTrialRow = (
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<f64>,
        Option<String>,
        i64,
        i64,
    );
    let row: MiningTrialRow = connection
        .query_row(
            "SELECT trial_json, state, candidate_id, experiment_id, evidence_id,
                    objective_value, failure_code, created_at_ns, updated_at_ns
             FROM mining_trials WHERE study_id = ?1 AND trial_id = ?2",
            params![study_id.to_string(), trial_id.to_string()],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                    row.get(8)?,
                ))
            },
        )
        .optional()?
        .ok_or(ExperimentError::MiningTrialNotFound { study_id, trial_id })?;
    let trial: fh_mining::SearchTrial = serde_json::from_str(&row.0)?;
    if trial.trial_id != trial_id {
        return Err(ExperimentError::MiningLineageMismatch);
    }
    Ok(MiningTrial {
        study_id,
        trial,
        state: MiningTrialState::parse(&row.1).ok_or(ExperimentError::CorruptIdentity {
            kind: "mining trial state",
            value: row.1,
        })?,
        candidate_id: row
            .2
            .map(|value| object_id(value, "candidate"))
            .transpose()?,
        experiment_id: row
            .3
            .map(|value| object_id(value, "experiment"))
            .transpose()?,
        evidence_id: row
            .4
            .map(|value| object_id(value, "evidence"))
            .transpose()?,
        objective_value: row.5,
        failure_code: row.6,
        created_at: timestamp(row.7),
        updated_at: timestamp(row.8),
    })
}

fn read_model_candidate(
    connection: &Connection,
    candidate_id: ObjectId,
) -> Result<Option<ModelCandidate>, ExperimentError> {
    type ModelRow = (String, String, String, String, i64);
    let row = connection
        .query_row(
            "SELECT study_id, model_hash, model_json, components_json, created_at_ns
             FROM model_candidates WHERE candidate_id = ?1",
            [candidate_id.to_string()],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .optional()?;
    let Some(row): Option<ModelRow> = row else {
        return Ok(None);
    };
    let model = serde_json::from_str::<fh_mining::ModelArtifact>(&row.2)?;
    model.verify_hash()?;
    if model.model_hash != content_hash(row.1, "model hash")? {
        return Err(ExperimentError::ModelLineageMismatch);
    }
    let components = serde_json::from_str::<Vec<ModelComponentLineage>>(&row.3)?;
    if components
        .iter()
        .map(|component| component.factor_id)
        .collect::<Vec<_>>()
        != model.components
    {
        return Err(ExperimentError::ModelLineageMismatch);
    }
    Ok(Some(ModelCandidate {
        candidate_id,
        study_id: object_id(row.0, "model study ID")?,
        model,
        components,
        created_at: timestamp(row.4),
    }))
}

const fn mining_trial_state(state: ExperimentState) -> MiningTrialState {
    match state {
        ExperimentState::Pending => MiningTrialState::ExperimentPending,
        ExperimentState::Running => MiningTrialState::ExperimentRunning,
        ExperimentState::Succeeded => MiningTrialState::Succeeded,
        ExperimentState::Failed => MiningTrialState::Failed,
        ExperimentState::Cancelled => MiningTrialState::Cancelled,
    }
}

fn update_mining_study_projection(
    transaction: &Transaction<'_>,
    study: &MiningStudy,
    now: TimestampNs,
) -> Result<(), ExperimentError> {
    let (total, terminal) = transaction.query_row(
        "SELECT COUNT(*), COALESCE(SUM(CASE WHEN state IN ('succeeded', 'failed', 'cancelled')
                                      THEN 1 ELSE 0 END), 0)
         FROM mining_trials WHERE study_id = ?1 AND rung = ?2",
        params![study.id.to_string(), i64::from(study.current_rung)],
        |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
    )?;
    let state = if total > 0 && terminal == total {
        MiningStudyState::AwaitingEvidence
    } else {
        MiningStudyState::Running
    };
    transaction.execute(
        "UPDATE mining_studies SET state = ?2, updated_at_ns = ?3 WHERE id = ?1",
        params![study.id.to_string(), state.as_str(), now.unix_nanos()],
    )?;
    Ok(())
}

fn versioned_metric(value: &str) -> bool {
    let Some((name, version)) = value.rsplit_once('@') else {
        return false;
    };
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte == b'_' || byte.is_ascii_digit())
        && version.parse::<u32>().is_ok_and(|version| version > 0)
}

fn find_experiment_by_key(
    connection: &Connection,
    experiment_key: ContentHash,
) -> Result<Option<ObjectId>, ExperimentError> {
    connection
        .query_row(
            "SELECT id FROM experiments WHERE experiment_key = ?1",
            [experiment_key.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|value| object_id(value, "experiment"))
        .transpose()
}

fn read_experiment(connection: &Connection, id: ObjectId) -> Result<Experiment, ExperimentError> {
    type ExperimentRow = (
        String,
        String,
        String,
        i64,
        i64,
        i64,
        i64,
        Option<String>,
        Option<String>,
        String,
        i64,
        Option<i64>,
        Option<i64>,
    );
    let row: ExperimentRow = connection
        .query_row(
            "SELECT experiment_key, descriptor_json, state,
                    reserved_experiments, reserved_scan_bytes, reserved_cpu_seconds,
                    attempt_count, evidence_id, artifact_manifest_hash, trace_id,
                    created_at_ns, started_at_ns, finished_at_ns
             FROM experiments WHERE id = ?1",
            [id.to_string()],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                    row.get(8)?,
                    row.get(9)?,
                    row.get(10)?,
                    row.get(11)?,
                    row.get(12)?,
                ))
            },
        )
        .optional()?
        .ok_or(ExperimentError::NotFound {
            object_type: "experiment",
            id,
        })?;
    Ok(Experiment {
        id,
        experiment_key: content_hash(row.0, "experiment key")?,
        descriptor: serde_json::from_str::<ExperimentDescriptor>(&row.1)?,
        state: ExperimentState::parse(&row.2).ok_or(ExperimentError::CorruptIdentity {
            kind: "experiment state",
            value: row.2,
        })?,
        reserved_budget: BudgetAmounts {
            experiments: from_sql(row.3, "reserved experiments")?,
            scan_bytes: from_sql(row.4, "reserved scan bytes")?,
            cpu_seconds: from_sql(row.5, "reserved cpu seconds")?,
        },
        attempt_count: u32::try_from(row.6).map_err(|_| ExperimentError::IntegerOverflow {
            field: "attempt count",
        })?,
        evidence_id: row
            .7
            .map(|value| object_id(value, "evidence"))
            .transpose()?,
        artifact_manifest_hash: row
            .8
            .map(|value| content_hash(value, "artifact manifest hash"))
            .transpose()?,
        trace_id: row.9,
        created_at: timestamp(row.10),
        started_at: optional_timestamp(row.11),
        finished_at: optional_timestamp(row.12),
    })
}

fn read_attempt(
    connection: &Connection,
    id: ObjectId,
) -> Result<ExperimentAttempt, ExperimentError> {
    let row = connection
        .query_row(
            "SELECT experiment_id, ordinal, state, failure_code, started_at_ns, finished_at_ns
             FROM attempts WHERE id = ?1",
            [id.to_string()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, Option<i64>>(5)?,
                ))
            },
        )
        .optional()?
        .ok_or(ExperimentError::NotFound {
            object_type: "experiment_attempt",
            id,
        })?;
    Ok(ExperimentAttempt {
        id,
        experiment_id: object_id(row.0, "experiment")?,
        ordinal: u32::try_from(row.1).map_err(|_| ExperimentError::IntegerOverflow {
            field: "attempt ordinal",
        })?,
        state: AttemptState::parse(&row.2).ok_or(ExperimentError::CorruptIdentity {
            kind: "attempt state",
            value: row.2,
        })?,
        failure_code: row.3,
        started_at: timestamp(row.4),
        finished_at: optional_timestamp(row.5),
    })
}

#[derive(Serialize)]
struct PromotionStateFacts {
    run: ResearchRun,
    candidates: Vec<Candidate>,
    evidence: Vec<EvidenceRecord>,
    model_candidates: Vec<ModelCandidate>,
}

fn promotion_state_hash(
    connection: &Connection,
    run_id: ObjectId,
) -> Result<ContentHash, ExperimentError> {
    let run = read_run(connection, run_id)?;
    let candidates = query_ids(
        connection,
        "SELECT id FROM candidates WHERE run_id = ?1 ORDER BY created_at_ns, id",
        run_id,
    )?
    .into_iter()
    .map(|id| read_candidate(connection, id))
    .collect::<Result<Vec<_>, _>>()?;
    let evidence = query_ids(
        connection,
        "SELECT id FROM evidence WHERE run_id = ?1 ORDER BY created_at_ns, id",
        run_id,
    )?
    .into_iter()
    .map(|id| read_evidence(connection, id))
    .collect::<Result<Vec<_>, _>>()?;
    let mut statement = connection.prepare(
        "SELECT m.candidate_id FROM model_candidates m
         JOIN candidates c ON c.id = m.candidate_id
         WHERE c.run_id = ?1 ORDER BY m.created_at_ns, m.candidate_id",
    )?;
    let model_ids = statement
        .query_map([run_id.to_string()], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    let model_candidates = model_ids
        .into_iter()
        .map(|id| {
            let id = object_id(id, "model candidate ID")?;
            read_model_candidate(connection, id)?.ok_or(ExperimentError::ModelCandidateNotFound(id))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(hash_canonical_json(&PromotionStateFacts {
        run,
        candidates,
        evidence,
        model_candidates,
    })?)
}

fn capability_for_view(view: EvaluationView) -> Capability {
    match view {
        EvaluationView::Exploration => Capability::ExperimentScreen,
        EvaluationView::Selection => Capability::ExperimentSelection,
        EvaluationView::LockedTest => Capability::ExperimentLockedTest,
    }
}

fn access_limits(grant: &AccessGrant, view: EvaluationView) -> Option<AccessLimits> {
    match view {
        EvaluationView::Exploration => None,
        EvaluationView::Selection => Some(grant.selection),
        EvaluationView::LockedTest => Some(grant.locked_test),
    }
}

fn enforce_and_increment_access(
    transaction: &Transaction<'_>,
    grant: &AccessGrant,
    candidate: &Candidate,
    view: EvaluationView,
) -> Result<(), ExperimentError> {
    let Some(limits) = access_limits(grant, view) else {
        return Ok(());
    };
    let view = view_name(view);
    let family = candidate.family_fingerprint.to_string();
    let family_count = split_access_count(transaction, candidate.run_id, view, "family", &family)?;
    let total_count = split_access_count(transaction, candidate.run_id, view, "total", "all")?;
    if limits
        .max_family_accesses
        .is_some_and(|limit| family_count >= u64::from(limit))
        || limits
            .max_total_accesses
            .is_some_and(|limit| total_count >= u64::from(limit))
    {
        return Err(ExperimentError::SplitAccessExceeded { view });
    }
    increment_split_access(transaction, candidate.run_id, view, "family", &family)?;
    increment_split_access(transaction, candidate.run_id, view, "total", "all")?;
    Ok(())
}

fn split_access_count(
    connection: &Connection,
    run_id: ObjectId,
    view: &str,
    scope_kind: &str,
    scope_key: &str,
) -> Result<u64, ExperimentError> {
    let count = connection
        .query_row(
            "SELECT access_count FROM split_access
             WHERE run_id = ?1 AND view = ?2 AND scope_kind = ?3 AND scope_key = ?4",
            params![run_id.to_string(), view, scope_kind, scope_key],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
        .unwrap_or_default();
    from_sql(count, "split access count")
}

fn increment_split_access(
    transaction: &Transaction<'_>,
    run_id: ObjectId,
    view: &str,
    scope_kind: &str,
    scope_key: &str,
) -> Result<(), ExperimentError> {
    transaction.execute(
        "INSERT INTO split_access (run_id, view, scope_kind, scope_key, access_count)
         VALUES (?1, ?2, ?3, ?4, 1)
         ON CONFLICT(run_id, view, scope_kind, scope_key)
         DO UPDATE SET access_count = access_count + 1",
        params![run_id.to_string(), view, scope_kind, scope_key],
    )?;
    Ok(())
}

fn ensure_wall_budget(
    connection: &Connection,
    run_id: ObjectId,
    now: TimestampNs,
) -> Result<(), ExperimentError> {
    let state = read_budget_at(connection, run_id, now)?;
    if state.consumed.wall_seconds >= state.total.wall_seconds {
        return Err(ExperimentError::BudgetExceeded {
            resource: "wall_seconds",
        });
    }
    Ok(())
}

fn consume_candidate_budget(
    transaction: &Transaction<'_>,
    run_id: ObjectId,
) -> Result<(), ExperimentError> {
    let state = read_budget(transaction, run_id)?;
    ensure_budget_available(
        state.total.candidates,
        0,
        state.consumed.candidates,
        1,
        "candidates",
    )?;
    transaction.execute(
        "UPDATE budgets SET consumed_candidates = consumed_candidates + 1 WHERE run_id = ?1",
        [run_id.to_string()],
    )?;
    Ok(())
}

fn reserve_budget(
    transaction: &Transaction<'_>,
    run_id: ObjectId,
    amount: BudgetAmounts,
) -> Result<(), ExperimentError> {
    let state = read_budget(transaction, run_id)?;
    ensure_budget_available(
        state.total.experiments,
        state.reserved.experiments,
        state.consumed.experiments,
        amount.experiments,
        "experiments",
    )?;
    ensure_budget_available(
        state.total.scan_bytes,
        state.reserved.scan_bytes,
        state.consumed.scan_bytes,
        amount.scan_bytes,
        "scan_bytes",
    )?;
    ensure_budget_available(
        state.total.cpu_seconds,
        state.reserved.cpu_seconds,
        state.consumed.cpu_seconds,
        amount.cpu_seconds,
        "cpu_seconds",
    )?;
    transaction.execute(
        "UPDATE budgets SET
         reserved_experiments = reserved_experiments + ?2,
         reserved_scan_bytes = reserved_scan_bytes + ?3,
         reserved_cpu_seconds = reserved_cpu_seconds + ?4
         WHERE run_id = ?1",
        params![
            run_id.to_string(),
            to_sql(amount.experiments, "reserve experiments")?,
            to_sql(amount.scan_bytes, "reserve scan bytes")?,
            to_sql(amount.cpu_seconds, "reserve cpu seconds")?
        ],
    )?;
    Ok(())
}

fn ensure_budget_available(
    total: u64,
    reserved: u64,
    consumed: u64,
    requested: u64,
    resource: &'static str,
) -> Result<(), ExperimentError> {
    let used = reserved
        .checked_add(consumed)
        .and_then(|value| value.checked_add(requested))
        .ok_or(ExperimentError::BudgetExceeded { resource })?;
    if used > total {
        return Err(ExperimentError::BudgetExceeded { resource });
    }
    Ok(())
}

fn release_budget(
    transaction: &Transaction<'_>,
    run_id: ObjectId,
    amount: BudgetAmounts,
) -> Result<(), ExperimentError> {
    transaction.execute(
        "UPDATE budgets SET
         reserved_experiments = reserved_experiments - ?2,
         reserved_scan_bytes = reserved_scan_bytes - ?3,
         reserved_cpu_seconds = reserved_cpu_seconds - ?4
         WHERE run_id = ?1",
        params![
            run_id.to_string(),
            to_sql(amount.experiments, "release experiments")?,
            to_sql(amount.scan_bytes, "release scan bytes")?,
            to_sql(amount.cpu_seconds, "release cpu seconds")?
        ],
    )?;
    Ok(())
}

fn consume_budget(
    transaction: &Transaction<'_>,
    run_id: ObjectId,
    amount: BudgetAmounts,
) -> Result<(), ExperimentError> {
    transaction.execute(
        "UPDATE budgets SET
         reserved_experiments = reserved_experiments - ?2,
         reserved_scan_bytes = reserved_scan_bytes - ?3,
         reserved_cpu_seconds = reserved_cpu_seconds - ?4,
         consumed_experiments = consumed_experiments + ?2,
         consumed_scan_bytes = consumed_scan_bytes + ?3,
         consumed_cpu_seconds = consumed_cpu_seconds + ?4
         WHERE run_id = ?1",
        params![
            run_id.to_string(),
            to_sql(amount.experiments, "consume experiments")?,
            to_sql(amount.scan_bytes, "consume scan bytes")?,
            to_sql(amount.cpu_seconds, "consume cpu seconds")?
        ],
    )?;
    Ok(())
}

fn update_candidate_after_evidence(
    transaction: &Transaction<'_>,
    candidate_id: ObjectId,
    view: EvaluationView,
) -> Result<(), ExperimentError> {
    let state = match view {
        EvaluationView::Exploration => CandidateState::Screened,
        EvaluationView::Selection | EvaluationView::LockedTest => CandidateState::Evaluated,
    };
    transaction.execute(
        "UPDATE candidates SET state = ?2
         WHERE id = ?1 AND state IN ('compiled', 'screened', 'evaluated')",
        params![candidate_id.to_string(), state.as_str()],
    )?;
    Ok(())
}

fn read_evidence(connection: &Connection, id: ObjectId) -> Result<EvidenceRecord, ExperimentError> {
    let row = connection
        .query_row(
            "SELECT experiment_id, run_id, candidate_id, bundle_json,
                    healthy, health_reason, created_at_ns
             FROM evidence WHERE id = ?1",
            [id.to_string()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, bool>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, i64>(6)?,
                ))
            },
        )
        .optional()?
        .ok_or(ExperimentError::NotFound {
            object_type: "evidence",
            id,
        })?;
    let bundle = serde_json::from_str::<EvidenceBundle>(&row.3)?;
    bundle.verify_hash()?;
    Ok(EvidenceRecord {
        id,
        experiment_id: object_id(row.0, "experiment")?,
        run_id: object_id(row.1, "run")?,
        candidate_id: object_id(row.2, "candidate")?,
        bundle,
        healthy: row.4,
        health_reason: row.5,
        created_at: timestamp(row.6),
    })
}

fn valid_decision_evidence(
    connection: &Connection,
    evidence_id: ObjectId,
    run_id: ObjectId,
    candidate_id: ObjectId,
) -> Result<bool, ExperimentError> {
    let exists = connection.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM evidence e
             JOIN experiments x ON x.id = e.experiment_id
             WHERE e.id = ?1 AND e.run_id = ?2 AND e.candidate_id = ?3
               AND e.healthy = 1 AND x.state = 'succeeded'
         )",
        params![
            evidence_id.to_string(),
            run_id.to_string(),
            candidate_id.to_string()
        ],
        |row| row.get::<_, bool>(0),
    )?;
    Ok(exists)
}

fn has_passing_selection_evidence(
    connection: &Connection,
    evidence_refs: &[ObjectId],
    run_id: ObjectId,
    candidate_id: ObjectId,
) -> Result<bool, ExperimentError> {
    for evidence_id in evidence_refs {
        let evidence = read_evidence(connection, *evidence_id)?;
        if evidence.run_id == run_id
            && evidence.candidate_id == candidate_id
            && evidence.healthy
            && evidence.bundle.view == EvaluationView::Selection
            && evidence.bundle.hard_gates.iter().all(|gate| gate.passed)
            && evidence.bundle.metrics.iter().all(|metric| metric.valid)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn register_factor_version_promotion(
    transaction: &Transaction<'_>,
    candidate: &Candidate,
    decision_id: ObjectId,
    evidence_refs: &[ObjectId],
    now: TimestampNs,
) -> Result<ObjectId, ExperimentError> {
    let run = read_run(transaction, candidate.run_id)?;
    let mut lineage = Vec::with_capacity(evidence_refs.len());
    for evidence_id in evidence_refs {
        let evidence = read_evidence(transaction, *evidence_id)?;
        let experiment = read_experiment(transaction, evidence.experiment_id)?;
        lineage.push(FactorVersionEvidenceLineage {
            evidence_id: *evidence_id,
            experiment_id: experiment.id,
            artifact_manifest_hash: experiment.artifact_manifest_hash.ok_or(
                ExperimentError::ExperimentArtifactUnavailable(experiment.id),
            )?,
            split_plan_hash: experiment.descriptor.split_plan_hash,
            evaluation_plan_hash: experiment.descriptor.evaluation_plan_hash,
            simulation_policy_hash: experiment.descriptor.simulation_policy_hash,
            engine_build_id: experiment.descriptor.engine_build_id,
            view: experiment.descriptor.view,
        });
    }
    lineage.sort_by_key(|item| item.evidence_id);

    let existing = transaction
        .query_row(
            "SELECT id, factor_spec_hash, plan_hash, state
             FROM factor_versions WHERE version_hash = ?1",
            [candidate.plan_hash.to_string()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            },
        )
        .optional()?;
    let factor_version_id = if let Some((id, spec_hash, plan_hash, state)) = existing {
        if spec_hash != candidate.factor_spec_hash.to_string()
            || plan_hash != candidate.plan_hash.to_string()
        {
            return Err(ExperimentError::FactorVersionIdentityMismatch);
        }
        let state = FactorVersionState::parse(&state).ok_or(ExperimentError::CorruptIdentity {
            kind: "factor version state",
            value: state,
        })?;
        if state != FactorVersionState::Active {
            return Err(ExperimentError::FactorVersionNotActive);
        }
        let id = object_id(id, "factor version")?;
        transaction.execute(
            "UPDATE factor_versions
             SET healthy = 1, health_reason = NULL, updated_at_ns = ?2
             WHERE id = ?1",
            params![id.to_string(), now.unix_nanos()],
        )?;
        id
    } else {
        let id = ObjectId::new();
        transaction.execute(
            "INSERT INTO factor_versions
             (id, version_hash, factor_spec_hash, plan_hash, state, healthy, health_reason,
              created_at_ns, updated_at_ns)
             VALUES (?1, ?2, ?3, ?4, ?5, 1, NULL, ?6, ?6)",
            params![
                id.to_string(),
                candidate.plan_hash.to_string(),
                candidate.factor_spec_hash.to_string(),
                candidate.plan_hash.to_string(),
                FactorVersionState::Active.as_str(),
                now.unix_nanos()
            ],
        )?;
        id
    };
    transaction.execute(
        "INSERT INTO factor_version_promotions
         (candidate_id, factor_version_id, run_id, decision_id, snapshot_id,
          evidence_lineage_json, created_at_ns)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            candidate.id.to_string(),
            factor_version_id.to_string(),
            candidate.run_id.to_string(),
            decision_id.to_string(),
            run.snapshot_id.to_string(),
            serde_json::to_string(&lineage)?,
            now.unix_nanos()
        ],
    )?;
    Ok(factor_version_id)
}

fn read_decision(connection: &Connection, id: ObjectId) -> Result<Decision, ExperimentError> {
    let row = connection
        .query_row(
            "SELECT run_id, candidate_id, action, reasoning_summary, next_hypothesis_delta,
                    confidence, actor, trace_id, created_at_ns
             FROM decisions WHERE id = ?1",
            [id.to_string()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, String>(7)?,
                    row.get::<_, i64>(8)?,
                ))
            },
        )
        .optional()?
        .ok_or(ExperimentError::NotFound {
            object_type: "decision",
            id,
        })?;
    let mut statement = connection.prepare(
        "SELECT evidence_id FROM decision_evidence WHERE decision_id = ?1 ORDER BY evidence_id",
    )?;
    let evidence_refs = statement
        .query_map([id.to_string()], |row| row.get::<_, String>(0))?
        .map(|result| {
            result
                .map_err(ExperimentError::from)
                .and_then(|value| object_id(value, "evidence"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Decision {
        id: Some(id),
        run_id: object_id(row.0, "run")?,
        candidate_id: object_id(row.1, "candidate")?,
        action: DecisionAction::parse(&row.2).ok_or(ExperimentError::CorruptIdentity {
            kind: "decision action",
            value: row.2,
        })?,
        evidence_refs,
        reasoning_summary: row.3,
        next_hypothesis_delta: row.4,
        confidence: Confidence::parse(&row.5).ok_or(ExperimentError::CorruptIdentity {
            kind: "decision confidence",
            value: row.5,
        })?,
        actor: row.6,
        trace_id: row.7,
        idempotency_key: String::new(),
        created_at: Some(timestamp(row.8)),
    })
}

fn find_idempotent(
    transaction: &Transaction<'_>,
    operation: &str,
    key: &str,
    request_hash: ContentHash,
) -> Result<Option<ObjectId>, ExperimentError> {
    let existing = transaction
        .query_row(
            "SELECT request_hash, object_id FROM idempotency
             WHERE operation = ?1 AND idempotency_key = ?2",
            params![operation, key],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?;
    let Some((stored_hash, id)) = existing else {
        return Ok(None);
    };
    if stored_hash != request_hash.to_string() {
        return Err(ExperimentError::IdempotencyConflict {
            key: key.to_owned(),
        });
    }
    object_id(id, "idempotent object").map(Some)
}

#[allow(clippy::too_many_arguments)]
fn save_idempotent(
    transaction: &Transaction<'_>,
    operation: &str,
    key: &str,
    request_hash: ContentHash,
    object_type: &str,
    object_id: ObjectId,
    now: TimestampNs,
) -> Result<(), ExperimentError> {
    transaction.execute(
        "INSERT INTO idempotency
         (operation, idempotency_key, request_hash, object_type, object_id, created_at_ns)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            operation,
            key,
            request_hash.to_string(),
            object_type,
            object_id.to_string(),
            now.unix_nanos()
        ],
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn append_audit(
    transaction: &Transaction<'_>,
    actor: &str,
    action: &str,
    object_type: &str,
    object_id: ObjectId,
    reason: Option<&str>,
    trace_id: &str,
    now: TimestampNs,
) -> Result<ObjectId, ExperimentError> {
    let event_id = ObjectId::new();
    transaction.execute(
        "INSERT INTO audit_events
         (event_id, actor, action, object_type, object_id, reason, occurred_at_ns, trace_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            event_id.to_string(),
            actor,
            action,
            object_type,
            object_id.to_string(),
            reason,
            now.unix_nanos(),
            trace_id
        ],
    )?;
    Ok(event_id)
}

fn view_name(view: EvaluationView) -> &'static str {
    match view {
        EvaluationView::Exploration => "exploration",
        EvaluationView::Selection => "selection",
        EvaluationView::LockedTest => "locked_test",
    }
}

fn serialize<T: Serialize>(value: &T) -> Result<String, ExperimentError> {
    Ok(serde_json::to_string(value)?)
}
