use fh_batch::ArtifactError;
use fh_eval::EvalError;
use fh_types::{
    CanonicalJsonError, ContentHash, ErrorCategory, ErrorCode, ErrorEnvelope, ObjectId,
};
use serde_json::json;
use thiserror::Error;

/// Persistent experiment orchestration failure.
#[derive(Debug, Error)]
pub enum ExperimentError {
    #[error("SQLite experiment store failed: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("experiment JSON failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("experiment artifact I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("data snapshot catalog validation failed: {0}")]
    DataCatalog(#[from] fh_data::CatalogError),
    #[error("data snapshot byte verification failed: {0}")]
    DataSnapshot(#[from] fh_data::SnapshotError),
    #[error("canonical request hashing failed: {0}")]
    Canonical(#[from] CanonicalJsonError),
    #[error("artifact verification failed: {0}")]
    Artifact(#[from] ArtifactError),
    #[error("evidence verification failed: {0}")]
    Evaluation(#[from] EvalError),
    #[error("mining contract failed: {0}")]
    Mining(#[from] fh_mining::MiningError),
    #[error("invalid persisted {kind} identity '{value}'")]
    CorruptIdentity { kind: &'static str, value: String },
    #[error("{object_type} {id} was not found")]
    NotFound {
        object_type: &'static str,
        id: ObjectId,
    },
    #[error("idempotency key '{key}' was reused with a different request")]
    IdempotencyConflict { key: String },
    #[error("run {0} is not running")]
    RunNotRunning(ObjectId),
    #[error("invalid research run transition from '{from}' to '{to}'")]
    InvalidRunTransition {
        from: &'static str,
        to: &'static str,
    },
    #[error("candidate {candidate_id} does not belong to run {run_id}")]
    CandidateRunMismatch {
        run_id: ObjectId,
        candidate_id: ObjectId,
    },
    #[error("candidate plan does not match the experiment descriptor")]
    CandidatePlanMismatch,
    #[error("snapshot {actual} does not match run snapshot {expected}")]
    SnapshotMismatch {
        expected: ObjectId,
        actual: ObjectId,
    },
    #[error("sealed snapshot manifest requires sealed_at and at least one partition")]
    IncompleteSnapshotManifest,
    #[error("snapshot strict-seal quality verification failed with {violations} violations")]
    SnapshotQualityRejected { violations: u64 },
    #[error("snapshot ID {0} conflicts with already registered immutable content")]
    SnapshotIdentityConflict(ObjectId),
    #[error("snapshot {0} is not sealed and healthy for new research")]
    SnapshotNotUsable(ObjectId),
    #[error("unsupported Data Snapshot set version '{0}'")]
    UnsupportedSnapshotSetVersion(String),
    #[error("Data Snapshot set must be non-empty, sorted, and contain unique members")]
    InvalidSnapshotSet,
    #[error("Data Snapshot set hash mismatch: expected {expected}, got {actual}")]
    SnapshotSetHashMismatch {
        expected: ContentHash,
        actual: ContentHash,
    },
    #[error("Data Snapshot set member '{0}' does not match a sealed registered snapshot")]
    SnapshotSetMemberMismatch(String),
    #[error("Research Run snapshot set does not contain required dataset '{0}'")]
    SnapshotDatasetMissing(String),
    #[error("budget is exhausted for '{resource}'")]
    BudgetExceeded { resource: &'static str },
    #[error("capability '{capability}' is required")]
    AuthorizationDenied { capability: &'static str },
    #[error("{view} access limit is exhausted")]
    SplitAccessExceeded { view: &'static str },
    #[error("invalid experiment transition from '{from}' to '{to}'")]
    InvalidExperimentTransition {
        from: &'static str,
        to: &'static str,
    },
    #[error("attempt {attempt_id} does not belong to experiment {experiment_id}")]
    AttemptExperimentMismatch {
        experiment_id: ObjectId,
        attempt_id: ObjectId,
    },
    #[error("artifact manifest identity does not match experiment/attempt")]
    ArtifactIdentityMismatch,
    #[error("experiment {0} does not have a succeeded committed artifact")]
    ExperimentArtifactUnavailable(ObjectId),
    #[error("artifact manifest lineage does not match the experiment descriptor")]
    ArtifactLineageMismatch,
    #[error("evidence view does not match the experiment view")]
    EvidenceViewMismatch,
    #[error("evidence hash mismatch: expected {expected}, got {actual}")]
    EvidenceHashMismatch {
        expected: ContentHash,
        actual: ContentHash,
    },
    #[error("decision requires at least one evidence reference")]
    EmptyEvidenceReferences,
    #[error("callers may not supply server-owned identity or timestamp fields")]
    CallerSuppliedIdentity,
    #[error("evidence {evidence_id} is not healthy succeeded evidence for this run/candidate")]
    InvalidEvidenceReference { evidence_id: ObjectId },
    #[error("request_promotion requires healthy selection Evidence with passing gates")]
    PromotionSelectionEvidenceRequired,
    #[error("request_promotion requires a trusted policy authorization")]
    PromotionAuthorizationRequired,
    #[error("promotion policy authorization is malformed or belongs to another run/candidate")]
    InvalidPromotionAuthorization,
    #[error("promotion policy state changed before the atomic Decision commit")]
    PromotionStateChanged,
    #[error("candidate {0} is not on the authorized Pareto frontier")]
    CandidateNotOnAuthorizedFrontier(ObjectId),
    #[error("candidate {0} is already promoted")]
    CandidateAlreadyPromoted(ObjectId),
    #[error("Factor Version content identity conflicts with its compiled candidate")]
    FactorVersionIdentityMismatch,
    #[error("an existing deprecated or archived Factor Version cannot be reactivated")]
    FactorVersionNotActive,
    #[error("invalid Factor Version transition from '{from}' to '{to}'")]
    InvalidFactorVersionTransition {
        from: &'static str,
        to: &'static str,
    },
    #[error("mining objective metric must be a non-empty versioned metric ID")]
    InvalidMiningObjective,
    #[error("mining study/trial/candidate/experiment lineage does not match")]
    MiningLineageMismatch,
    #[error("combination model Candidate/component/artifact lineage does not match")]
    ModelLineageMismatch,
    #[error("model Candidate {0} was not found after registration")]
    ModelCandidateNotFound(ObjectId),
    #[error("mining trial {trial_id} was not found in study {study_id}")]
    MiningTrialNotFound {
        study_id: ObjectId,
        trial_id: ContentHash,
    },
    #[error("mining objective metric '{metric}' is missing or invalid in healthy Evidence")]
    MissingMiningObjective { metric: String },
    #[error("integer value for '{field}' exceeds the SQLite range")]
    IntegerOverflow { field: &'static str },
}

impl ExperimentError {
    /// Converts a domain failure into the transport-neutral public error contract.
    #[must_use]
    #[allow(clippy::too_many_lines)]
    pub fn envelope(&self) -> ErrorEnvelope {
        let (code, category, retryable, impact, next_step) = if matches!(
            self,
            Self::AuthorizationDenied { .. } | Self::SplitAccessExceeded { .. }
        ) {
            (
                ErrorCode::CapabilityDenied,
                ErrorCategory::Authorization,
                false,
                "the requested governed operation was not authorized",
                "use an authorized capability or request policy approval",
            )
        } else if matches!(self, Self::BudgetExceeded { .. }) {
            (
                ErrorCode::BudgetExceeded,
                ErrorCategory::Budget,
                false,
                "no new governed work was committed",
                "finish the run as budget_exhausted or create a new run with a reviewed budget",
            )
        } else if matches!(
            self,
            Self::NotFound { .. }
                | Self::ModelCandidateNotFound(_)
                | Self::MiningTrialNotFound { .. }
        ) {
            (
                ErrorCode::ObjectNotFound,
                ErrorCategory::NotFound,
                false,
                "the requested object could not be read or changed",
                "verify the object ID and the owning research run",
            )
        } else if matches!(
            self,
            Self::DataCatalog(_)
                | Self::DataSnapshot(_)
                | Self::IncompleteSnapshotManifest
                | Self::SnapshotQualityRejected { .. }
                | Self::SnapshotNotUsable(_)
                | Self::SnapshotSetMemberMismatch(_)
                | Self::SnapshotDatasetMissing(_)
        ) {
            (
                ErrorCode::DataQualityRejected,
                ErrorCategory::DataQuality,
                false,
                "the snapshot, dependent experiment, or promotion remains unusable",
                "repair and seal a replacement snapshot, then create a new snapshot set",
            )
        } else if matches!(self, Self::Sqlite(_) | Self::Io(_)) {
            (
                ErrorCode::StorageFailed,
                ErrorCategory::Storage,
                true,
                "the metadata or artifact operation did not commit",
                "check storage availability and retry with the same idempotency key",
            )
        } else if matches!(
            self,
            Self::IdempotencyConflict { .. }
                | Self::RunNotRunning(_)
                | Self::InvalidRunTransition { .. }
                | Self::CandidateRunMismatch { .. }
                | Self::CandidatePlanMismatch
                | Self::SnapshotMismatch { .. }
                | Self::SnapshotIdentityConflict(_)
                | Self::SnapshotSetHashMismatch { .. }
                | Self::InvalidExperimentTransition { .. }
                | Self::AttemptExperimentMismatch { .. }
                | Self::ArtifactIdentityMismatch
                | Self::ArtifactLineageMismatch
                | Self::EvidenceViewMismatch
                | Self::EvidenceHashMismatch { .. }
                | Self::InvalidEvidenceReference { .. }
                | Self::PromotionSelectionEvidenceRequired
                | Self::PromotionAuthorizationRequired
                | Self::InvalidPromotionAuthorization
                | Self::PromotionStateChanged
                | Self::CandidateNotOnAuthorizedFrontier(_)
                | Self::CandidateAlreadyPromoted(_)
                | Self::FactorVersionIdentityMismatch
                | Self::FactorVersionNotActive
                | Self::InvalidFactorVersionTransition { .. }
                | Self::MiningLineageMismatch
                | Self::ModelLineageMismatch
        ) {
            (
                ErrorCode::StateConflict,
                ErrorCategory::Conflict,
                false,
                "no conflicting state transition was committed",
                "refresh the current object state and submit a new idempotent request",
            )
        } else if matches!(
            self,
            Self::Artifact(_) | Self::Evaluation(_) | Self::Mining(_)
        ) {
            (
                ErrorCode::ExecutionFailed,
                ErrorCategory::Execution,
                false,
                "the experiment result was not published as a succeeded fact",
                "inspect the diagnostic, correct the plan or input, and create a new attempt",
            )
        } else {
            (
                ErrorCode::ValidationFailed,
                ErrorCategory::Validation,
                false,
                "the request was rejected before a new fact was committed",
                "correct the typed request using the reported invariant and retry",
            )
        };
        ErrorEnvelope::new(code, category, self.to_string(), retryable).with_details(json!({
            "impact": impact,
            "next_step": next_step,
        }))
    }
}
