//! Deterministic, governed parameter search and multi-factor modelling.

mod family;
mod ledger;
mod model;
mod novelty;
mod search;

pub use family::{
    MutationBatch, MutationPlan, MutationVariant, RejectedMutation, TypedGrammarMutator,
    factor_family_fingerprint,
};
pub use ledger::{AttemptLedger, AttemptRecord, AttemptState, MultipleTestingSummary};
pub use model::{
    CombinationMethod, FeatureRow, FittedPreprocessor, MissingPolicy, ModelArtifact, ModelDataset,
    ModelFitRequest, ModelFitter, ModelPrediction, PreprocessPlan, TrainingView, WalkForwardFold,
    WalkForwardResult,
};
pub use novelty::{
    CorrelationEdge, FactorSeries, NoveltyAnalyzer, NoveltyReport, NoveltyScore, ResidualizedSeries,
};
pub use search::{
    CompletedTrial, ParameterDomain, ParameterOptimizer, SearchBatch, SearchPlan, SearchStrategy,
    SearchTrial,
};

use fh_types::{CanonicalJsonError, ContentHash};
use thiserror::Error;

/// Failure raised by a deterministic mining primitive.
#[derive(Debug, Error)]
pub enum MiningError {
    #[error("invalid mining JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("canonical mining identity failed: {0}")]
    Canonical(#[from] CanonicalJsonError),
    #[error("invalid FactorSpec: {0}")]
    Ir(#[from] fh_ir::IrError),
    #[error("typed mutation failed compilation: {0}")]
    Compile(#[from] fh_compiler::CompileError),
    #[error("unsupported mining schema version '{0}'")]
    UnsupportedVersion(String),
    #[error("FactorSpec must be a JSON object")]
    FactorSpecMustBeObject,
    #[error("parameter '{0}' is missing from the base FactorSpec")]
    UnknownParameter(String),
    #[error("parameter domain '{0}' is empty")]
    EmptyDomain(String),
    #[error("parameter domain '{0}' contains duplicate values")]
    DuplicateDomainValue(String),
    #[error("parameter domain '{0}' contains a non-finite float")]
    NonFiniteDomain(String),
    #[error("parameter '{name}' has type '{actual}' but domain requires '{expected}'")]
    ParameterTypeMismatch {
        name: String,
        expected: &'static str,
        actual: &'static str,
    },
    #[error("search plan must request at least one trial")]
    ZeroTrials,
    #[error("search space cardinality overflow")]
    SearchSpaceOverflow,
    #[error("successive halving requires reduction_factor >= 2")]
    InvalidReductionFactor,
    #[error("successive-halving resource bounds are invalid")]
    InvalidResourceBounds,
    #[error("completed trial does not belong to this successive-halving plan")]
    ForeignTrial,
    #[error("search batch identity or lineage is inconsistent")]
    SearchBatchMismatch,
    #[error("completed trial objective must be finite")]
    NonFiniteObjective,
    #[error("mutation operator '{0}' is not present in the base FactorSpec")]
    UnknownMutationOperator(String),
    #[error("mutation plan produced more variants than its max_variants limit")]
    MutationLimitExceeded,
    #[error("factor series '{0}' has a different row count")]
    RowCountMismatch(ContentHash),
    #[error("factor series '{0}' is duplicated")]
    DuplicateFactor(ContentHash),
    #[error("factor universe requires at least one series")]
    EmptyFactorUniverse,
    #[error("correlation threshold must be finite and in [0, 1]")]
    InvalidCorrelationThreshold,
    #[error("target factor '{0}' is not present")]
    MissingTarget(ContentHash),
    #[error("ridge lambda must be finite and non-negative")]
    InvalidRidgeLambda,
    #[error("linear system is singular")]
    SingularSystem,
    #[error("residualization has too few complete rows")]
    InsufficientResidualRows,
    #[error("training dataset contains no usable rows")]
    EmptyTrainingSet,
    #[error("training feature set is empty")]
    EmptyFeatureSet,
    #[error("feature '{0}' is missing from a model row")]
    MissingFeature(ContentHash),
    #[error("feature '{0}' has no finite training values")]
    EmptyFeatureValues(ContentHash),
    #[error("preprocess clip_stddevs must be finite and positive")]
    InvalidClip,
    #[error("walk-forward fold '{0}' has invalid or overlapping bounds")]
    InvalidFold(String),
    #[error("model artifact hash mismatch: expected {expected}, actual {actual}")]
    ModelHashMismatch {
        expected: ContentHash,
        actual: ContentHash,
    },
    #[error("attempt '{0}' is already registered")]
    DuplicateAttempt(ContentHash),
    #[error("attempt '{0}' is not registered")]
    UnknownAttempt(ContentHash),
    #[error("attempt '{0}' is already terminal")]
    TerminalAttempt(ContentHash),
    #[error("p-value must be finite and in [0, 1]")]
    InvalidPValue,
    #[error("family-wise alpha must be finite and in (0, 1)")]
    InvalidAlpha,
}

#[cfg(test)]
mod tests;
