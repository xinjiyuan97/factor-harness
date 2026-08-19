use std::collections::BTreeSet;

use fh_batch::ArtifactManifest;
use fh_data::{DataSnapshotManifest, SnapshotState};
use fh_eval::{EvaluationView, EvidenceBundle};
use fh_mining::{ModelArtifact, SearchBatch, SearchPlan, SearchTrial};
use fh_types::{CanonicalJsonError, ContentHash, ObjectId, TimestampNs, hash_canonical_json};
use serde::{Deserialize, Serialize};

/// Research-run lifecycle state.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResearchRunState {
    Created,
    Validating,
    Running,
    AwaitingApproval,
    Paused,
    Completed,
    BudgetExhausted,
    Cancelling,
    Cancelled,
    Failed,
}

impl ResearchRunState {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Validating => "validating",
            Self::Running => "running",
            Self::AwaitingApproval => "awaiting_approval",
            Self::Paused => "paused",
            Self::Completed => "completed",
            Self::BudgetExhausted => "budget_exhausted",
            Self::Cancelling => "cancelling",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "created" => Self::Created,
            "validating" => Self::Validating,
            "running" => Self::Running,
            "awaiting_approval" => Self::AwaitingApproval,
            "paused" => Self::Paused,
            "completed" => Self::Completed,
            "budget_exhausted" => Self::BudgetExhausted,
            "cancelling" => Self::Cancelling,
            "cancelled" => Self::Cancelled,
            "failed" => Self::Failed,
            _ => return None,
        })
    }
}

/// Candidate lifecycle state.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CandidateState {
    Compiled,
    Screened,
    Evaluated,
    Rejected,
    Promoted,
}

impl CandidateState {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Compiled => "compiled",
            Self::Screened => "screened",
            Self::Evaluated => "evaluated",
            Self::Rejected => "rejected",
            Self::Promoted => "promoted",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "compiled" => Self::Compiled,
            "screened" => Self::Screened,
            "evaluated" => Self::Evaluated,
            "rejected" => Self::Rejected,
            "promoted" => Self::Promoted,
            _ => return None,
        })
    }
}

/// Experiment lifecycle state.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExperimentState {
    Pending,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl ExperimentState {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "pending" => Self::Pending,
            "running" => Self::Running,
            "succeeded" => Self::Succeeded,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            _ => return None,
        })
    }
}

/// One immutable worker attempt state.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptState {
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl AttemptState {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "running" => Self::Running,
            "succeeded" => Self::Succeeded,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            _ => return None,
        })
    }
}

/// Counted experiment resources.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct BudgetAmounts {
    pub experiments: u64,
    pub scan_bytes: u64,
    pub cpu_seconds: u64,
}

/// Whole-run limits and usage, including non-reservable candidate and wall-clock budgets.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct RunBudget {
    pub experiments: u64,
    pub candidates: u64,
    pub scan_bytes: u64,
    pub cpu_seconds: u64,
    pub wall_seconds: u64,
}

/// Total, reserved, and consumed budget snapshot.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BudgetState {
    pub total: RunBudget,
    pub reserved: BudgetAmounts,
    pub consumed: RunBudget,
}

/// Request to create an immediately runnable research run.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CreateRun {
    pub objective_hash: ContentHash,
    pub policy_hash: ContentHash,
    pub snapshot_id: ObjectId,
    pub budget: RunBudget,
    pub actor: String,
    pub trace_id: String,
    pub idempotency_key: String,
}

/// Persistent research run.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ResearchRun {
    pub id: ObjectId,
    pub objective_hash: ContentHash,
    pub policy_hash: ContentHash,
    pub snapshot_id: ObjectId,
    pub state: ResearchRunState,
    pub created_at: TimestampNs,
    pub updated_at: TimestampNs,
}

/// Trusted registration of a byte-verified sealed Data Snapshot.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RegisterDataSnapshot {
    pub manifest: DataSnapshotManifest,
    pub actor: String,
    pub trace_id: String,
    pub idempotency_key: String,
}

/// Persisted snapshot contract plus mutable health/lifecycle projection.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RegisteredDataSnapshot {
    pub manifest: DataSnapshotManifest,
    pub state: SnapshotState,
    pub health_reason: Option<String>,
    pub registered_at: TimestampNs,
    pub updated_at: TimestampNs,
}

/// One exact dataset member of a Research Run snapshot set.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct DataSnapshotSetMember {
    pub dataset_ref: String,
    pub snapshot_id: ObjectId,
    pub manifest_hash: ContentHash,
}

/// Immutable set of dataset snapshots that collectively back one Research Run.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DataSnapshotSetManifest {
    pub schema_version: String,
    pub snapshot_id: ObjectId,
    pub members: Vec<DataSnapshotSetMember>,
    pub manifest_hash: ContentHash,
}

impl DataSnapshotSetManifest {
    /// Builds a canonical set sorted by dataset reference and seals its content identity.
    ///
    /// # Errors
    ///
    /// Returns an error when canonical JSON hashing fails.
    pub fn new(
        snapshot_id: ObjectId,
        mut members: Vec<DataSnapshotSetMember>,
    ) -> Result<Self, CanonicalJsonError> {
        members.sort();
        let manifest_hash = hash_canonical_json(&serde_json::json!({
            "schema_version": "1.0",
            "snapshot_id": snapshot_id,
            "members": members,
        }))?;
        Ok(Self {
            schema_version: "1.0".to_owned(),
            snapshot_id,
            members,
            manifest_hash,
        })
    }

    /// Recomputes the self-excluding content identity.
    ///
    /// # Errors
    ///
    /// Returns an error when canonical JSON hashing fails.
    pub fn computed_hash(&self) -> Result<ContentHash, CanonicalJsonError> {
        hash_canonical_json(&serde_json::json!({
            "schema_version": self.schema_version,
            "snapshot_id": self.snapshot_id,
            "members": self.members,
        }))
    }
}

/// Trusted registration request for a verified Data Snapshot set.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RegisterDataSnapshotSet {
    pub manifest: DataSnapshotSetManifest,
    pub actor: String,
    pub trace_id: String,
    pub idempotency_key: String,
}

/// Persisted Research Run snapshot set plus mutable health projection.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RegisteredDataSnapshotSet {
    pub manifest: DataSnapshotSetManifest,
    pub state: SnapshotState,
    pub health_reason: Option<String>,
    pub registered_at: TimestampNs,
    pub updated_at: TimestampNs,
}

/// Idempotent research-run lifecycle transition request.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TransitionRun {
    pub run_id: ObjectId,
    pub state: ResearchRunState,
    pub reason: String,
    pub actor: String,
    pub trace_id: String,
    pub idempotency_key: String,
}

/// Request to register one immutable compiled candidate.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CreateCandidate {
    pub run_id: ObjectId,
    pub factor_spec_hash: ContentHash,
    pub family_fingerprint: ContentHash,
    pub plan_hash: ContentHash,
    pub actor: String,
    pub trace_id: String,
    pub idempotency_key: String,
}

/// Persistent candidate identity and lineage.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Candidate {
    pub id: ObjectId,
    pub run_id: ObjectId,
    pub factor_spec_hash: ContentHash,
    pub family_fingerprint: ContentHash,
    pub plan_hash: ContentHash,
    pub state: CandidateState,
    pub created_at: TimestampNs,
}

/// Governed lifecycle for one immutable semantic Factor Version.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FactorVersionState {
    Active,
    Deprecated,
    Archived,
}

impl FactorVersionState {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Deprecated => "deprecated",
            Self::Archived => "archived",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "active" => Self::Active,
            "deprecated" => Self::Deprecated,
            "archived" => Self::Archived,
            _ => return None,
        })
    }
}

/// One verified Evidence/artifact edge retained by a promotion.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FactorVersionEvidenceLineage {
    pub evidence_id: ObjectId,
    pub experiment_id: ObjectId,
    pub artifact_manifest_hash: ContentHash,
    pub split_plan_hash: ContentHash,
    pub evaluation_plan_hash: ContentHash,
    pub simulation_policy_hash: Option<ContentHash>,
    pub engine_build_id: String,
    pub view: EvaluationView,
}

/// One append-only promotion of a Candidate into a semantic Factor Version.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FactorVersionPromotion {
    pub run_id: ObjectId,
    pub candidate_id: ObjectId,
    pub decision_id: ObjectId,
    pub snapshot_id: ObjectId,
    pub evidence: Vec<FactorVersionEvidenceLineage>,
    pub created_at: TimestampNs,
}

/// Immutable factor identity plus governed mutable lifecycle/health projection.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FactorVersion {
    pub id: ObjectId,
    /// Semantic content identity. It is the immutable compiled Execution Plan hash.
    pub version_hash: ContentHash,
    pub factor_spec_hash: ContentHash,
    pub plan_hash: ContentHash,
    pub state: FactorVersionState,
    pub healthy: bool,
    pub health_reason: Option<String>,
    pub promotions: Vec<FactorVersionPromotion>,
    pub created_at: TimestampNs,
    pub updated_at: TimestampNs,
}

/// Idempotent deprecation/archive transition for a Factor Version.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TransitionFactorVersion {
    pub factor_version_id: ObjectId,
    pub state: FactorVersionState,
    pub reason: String,
    pub actor: String,
    pub trace_id: String,
    pub idempotency_key: String,
}

/// Persistent lifecycle for one governed optimizer study.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MiningStudyState {
    Running,
    AwaitingEvidence,
    BudgetExhausted,
    Completed,
    Failed,
}

impl MiningStudyState {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::AwaitingEvidence => "awaiting_evidence",
            Self::BudgetExhausted => "budget_exhausted",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "running" => Self::Running,
            "awaiting_evidence" => Self::AwaitingEvidence,
            "budget_exhausted" => Self::BudgetExhausted,
            "completed" => Self::Completed,
            "failed" => Self::Failed,
            _ => return None,
        })
    }
}

/// Persistent lifecycle projection for one generated search trial.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MiningTrialState {
    Planned,
    CandidateReady,
    ExperimentPending,
    ExperimentRunning,
    Succeeded,
    Failed,
    Cancelled,
}

impl MiningTrialState {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Planned => "planned",
            Self::CandidateReady => "candidate_ready",
            Self::ExperimentPending => "experiment_pending",
            Self::ExperimentRunning => "experiment_running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "planned" => Self::Planned,
            "candidate_ready" => Self::CandidateReady,
            "experiment_pending" => Self::ExperimentPending,
            "experiment_running" => Self::ExperimentRunning,
            "succeeded" => Self::Succeeded,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            _ => return None,
        })
    }
}

/// Atomic request to persist a generated search batch before any trial executes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CreateMiningStudy {
    pub run_id: ObjectId,
    pub search_plan: SearchPlan,
    pub search_batch: SearchBatch,
    pub objective_metric_id: String,
    pub actor: String,
    pub trace_id: String,
    pub idempotency_key: String,
}

/// Governed parameter-search study and its immutable optimizer configuration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MiningStudy {
    pub id: ObjectId,
    pub run_id: ObjectId,
    pub plan_hash: ContentHash,
    pub family_fingerprint: ContentHash,
    pub search_plan: SearchPlan,
    pub objective_metric_id: String,
    pub state: MiningStudyState,
    pub current_rung: u32,
    pub created_at: TimestampNs,
    pub updated_at: TimestampNs,
}

/// Persisted optimizer trial linked to candidate, experiment, and executor Evidence.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MiningTrial {
    pub study_id: ObjectId,
    pub trial: SearchTrial,
    pub state: MiningTrialState,
    pub candidate_id: Option<ObjectId>,
    pub experiment_id: Option<ObjectId>,
    pub evidence_id: Option<ObjectId>,
    pub objective_value: Option<f64>,
    pub failure_code: Option<String>,
    pub created_at: TimestampNs,
    pub updated_at: TimestampNs,
}

/// Idempotent lineage attachment from an optimizer trial to a compiled candidate.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LinkMiningCandidate {
    pub study_id: ObjectId,
    pub trial_id: ContentHash,
    pub candidate_id: ObjectId,
    pub actor: String,
    pub trace_id: String,
}

/// Idempotent lineage attachment from an optimizer trial to its governed experiment.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LinkMiningExperiment {
    pub study_id: ObjectId,
    pub trial_id: ContentHash,
    pub experiment_id: ObjectId,
    pub actor: String,
    pub trace_id: String,
}

/// Idempotent request to append the optimizer-selected next rung or complete a study.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AdvanceMiningStudy {
    pub study_id: ObjectId,
    pub expected_current_rung: u32,
    pub next_trials: Vec<SearchTrial>,
    pub actor: String,
    pub trace_id: String,
    pub idempotency_key: String,
}

/// Verified component lineage retained by a combination-model Candidate.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ModelComponentLineage {
    pub factor_id: ContentHash,
    pub candidate_id: ObjectId,
    pub source_experiment_id: ObjectId,
    pub source_evidence_id: ObjectId,
    pub novelty_evidence_id: ObjectId,
    pub source_manifest_hash: ContentHash,
    pub factor_values_hash: ContentHash,
}

/// Atomic registration request for an immutable fitted-model Candidate.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RegisterModelCandidate {
    pub candidate_id: ObjectId,
    pub study_id: ObjectId,
    pub model: ModelArtifact,
    pub components: Vec<ModelComponentLineage>,
    pub actor: String,
    pub trace_id: String,
    pub idempotency_key: String,
}

/// Persistent fitted-model identity and all component/training lineage.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelCandidate {
    pub candidate_id: ObjectId,
    pub study_id: ObjectId,
    pub model: ModelArtifact,
    pub components: Vec<ModelComponentLineage>,
    pub created_at: TimestampNs,
}

/// Tool capabilities minted by the trusted policy boundary.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    ExperimentScreen,
    ExperimentSelection,
    ExperimentLockedTest,
}

impl Capability {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::ExperimentScreen => "experiment:screen",
            Self::ExperimentSelection => "experiment:selection",
            Self::ExperimentLockedTest => "experiment:locked_test",
        }
    }
}

/// Per-family and total access ceiling for a governed split.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct AccessLimits {
    pub max_family_accesses: Option<u32>,
    pub max_total_accesses: Option<u32>,
}

/// Trusted authorization context supplied by the policy layer.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AccessGrant {
    pub actor: String,
    pub capabilities: BTreeSet<Capability>,
    pub selection: AccessLimits,
    pub locked_test: AccessLimits,
}

impl AccessGrant {
    /// Creates a grant containing only the supplied capabilities and no split limits.
    pub fn unrestricted(actor: impl Into<String>, capabilities: BTreeSet<Capability>) -> Self {
        Self {
            actor: actor.into(),
            capabilities,
            selection: AccessLimits::default(),
            locked_test: AccessLimits::default(),
        }
    }
}

/// Immutable descriptor whose canonical hash is the experiment fact identity.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExperimentDescriptor {
    pub run_id: ObjectId,
    pub candidate_id: ObjectId,
    pub snapshot_id: ObjectId,
    pub split_plan_hash: ContentHash,
    pub evaluation_plan_hash: ContentHash,
    pub simulation_policy_hash: Option<ContentHash>,
    pub engine_build_id: String,
    pub plan_hash: ContentHash,
    pub view: EvaluationView,
}

/// Authorized experiment creation request.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CreateExperiment {
    pub descriptor: ExperimentDescriptor,
    pub reserve: BudgetAmounts,
    pub trace_id: String,
    pub idempotency_key: String,
}

/// Persistent experiment handle.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Experiment {
    pub id: ObjectId,
    pub experiment_key: ContentHash,
    pub descriptor: ExperimentDescriptor,
    pub state: ExperimentState,
    pub reserved_budget: BudgetAmounts,
    pub attempt_count: u32,
    pub evidence_id: Option<ObjectId>,
    pub artifact_manifest_hash: Option<ContentHash>,
    pub trace_id: String,
    pub created_at: TimestampNs,
    pub started_at: Option<TimestampNs>,
    pub finished_at: Option<TimestampNs>,
}

/// Request to start a new attempt for a pending/retryable experiment.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BeginAttempt {
    pub experiment_id: ObjectId,
    pub actor: String,
    pub idempotency_key: String,
}

/// Persistent worker attempt.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExperimentAttempt {
    pub id: ObjectId,
    pub experiment_id: ObjectId,
    pub ordinal: u32,
    pub state: AttemptState,
    pub failure_code: Option<String>,
    pub started_at: TimestampNs,
    pub finished_at: Option<TimestampNs>,
}

/// Atomic artifact/evidence commit request.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CommitResult {
    pub experiment_id: ObjectId,
    pub attempt_id: ObjectId,
    pub artifact_manifest: ArtifactManifest,
    pub evidence: EvidenceBundle,
    pub actor: String,
}

/// Attempt failure and retry policy.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FailAttempt {
    pub experiment_id: ObjectId,
    pub attempt_id: ObjectId,
    pub failure_code: String,
    pub retryable: bool,
    pub actor: String,
    pub idempotency_key: String,
}

/// Idempotent cooperative cancellation request.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CancelExperiment {
    pub experiment_id: ObjectId,
    pub reason: String,
    pub actor: String,
    pub idempotency_key: String,
}

/// Succeeded executor evidence plus mutable health projection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EvidenceRecord {
    pub id: ObjectId,
    pub experiment_id: ObjectId,
    pub run_id: ObjectId,
    pub candidate_id: ObjectId,
    pub bundle: EvidenceBundle,
    pub healthy: bool,
    pub health_reason: Option<String>,
    pub created_at: TimestampNs,
}

/// Agent/policy decision action.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionAction {
    Refine,
    Reject,
    RequestSelection,
    RequestPromotion,
    Stop,
}

impl DecisionAction {
    /// Returns the stable wire action name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Refine => "refine",
            Self::Reject => "reject",
            Self::RequestSelection => "request_selection",
            Self::RequestPromotion => "request_promotion",
            Self::Stop => "stop",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "refine" => Self::Refine,
            "reject" => Self::Reject,
            "request_selection" => Self::RequestSelection,
            "request_promotion" => Self::RequestPromotion,
            "stop" => Self::Stop,
            _ => return None,
        })
    }
}

/// Human/agent confidence label; never treated as statistical confidence.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Confidence {
    Low,
    Medium,
    High,
}

impl Confidence {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "low" => Self::Low,
            "medium" => Self::Medium,
            "high" => Self::High,
            _ => return None,
        })
    }
}

/// Append-only decision request/result.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Decision {
    pub id: Option<ObjectId>,
    pub run_id: ObjectId,
    pub candidate_id: ObjectId,
    pub action: DecisionAction,
    pub evidence_refs: Vec<ObjectId>,
    pub reasoning_summary: String,
    pub next_hypothesis_delta: Option<String>,
    pub confidence: Confidence,
    pub actor: String,
    pub trace_id: String,
    pub idempotency_key: String,
    pub created_at: Option<TimestampNs>,
}

/// Trusted, optimistic promotion guard produced by the Rust Policy/Gateway boundary.
///
/// This object is not exposed by the CLI or Python low-level Experiment API. The Experiment
/// Service re-hashes the governed Run state inside its promotion transaction before accepting it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PromotionAuthorization {
    pub run_id: ObjectId,
    pub candidate_id: ObjectId,
    pub policy_version: String,
    pub state_hash: ContentHash,
    pub frontier: Vec<ObjectId>,
}

/// Append-only audit envelope.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AuditEvent {
    pub sequence: u64,
    pub event_id: ObjectId,
    pub actor: String,
    pub action: String,
    pub object_type: String,
    pub object_id: ObjectId,
    pub reason: Option<String>,
    pub occurred_at: TimestampNs,
    pub trace_id: String,
}
