//! SQLite-backed research run, budget, experiment, evidence, and decision service.

mod error;
mod model;
mod store;

pub use error::ExperimentError;
pub use model::{
    AccessGrant, AccessLimits, AdvanceMiningStudy, AttemptState, AuditEvent, BeginAttempt,
    BudgetAmounts, BudgetState, CancelExperiment, Candidate, CandidateState, Capability,
    CommitResult, Confidence, CreateCandidate, CreateExperiment, CreateMiningStudy, CreateRun,
    DataSnapshotSetManifest, DataSnapshotSetMember, Decision, DecisionAction, EvidenceRecord,
    Experiment, ExperimentAttempt, ExperimentDescriptor, ExperimentState, FactorVersion,
    FactorVersionEvidenceLineage, FactorVersionPromotion, FactorVersionState, FailAttempt,
    LinkMiningCandidate, LinkMiningExperiment, MiningStudy, MiningStudyState, MiningTrial,
    MiningTrialState, ModelCandidate, ModelComponentLineage, PromotionAuthorization,
    RegisterDataSnapshot, RegisterDataSnapshotSet, RegisterModelCandidate, RegisteredDataSnapshot,
    RegisteredDataSnapshotSet, ResearchRun, ResearchRunState, RunBudget, TransitionFactorVersion,
    TransitionRun,
};
pub use store::SqliteExperimentStore;

#[cfg(test)]
mod tests;
