//! Capability, evidence visibility, promotion-gate, and Pareto policy engine.

use std::collections::BTreeSet;

use fh_eval::{EvaluationView, EvidenceBundle, GateResult, MetricResult};
use fh_experiment::{AccessGrant, AccessLimits, Capability as ExperimentCapability};
use fh_types::{ContentHash, ObjectId, canonical_json_bytes};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Agent-visible capability names. Tokens are minted only by the trusted policy boundary.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum Capability {
    #[serde(rename = "research:get_context")]
    ResearchGetContext,
    #[serde(rename = "catalog:read_summary")]
    CatalogReadSummary,
    #[serde(rename = "memory:search")]
    MemorySearch,
    #[serde(rename = "candidate:compile")]
    CandidateCompile,
    #[serde(rename = "mining:optimize")]
    MiningOptimize,
    #[serde(rename = "mining:analyze")]
    MiningAnalyze,
    #[serde(rename = "mining:fit_model")]
    MiningFitModel,
    #[serde(rename = "hft:replay")]
    HftReplay,
    #[serde(rename = "hft:simulate")]
    HftSimulate,
    #[serde(rename = "experiment:screen")]
    ExperimentScreen,
    #[serde(rename = "experiment:selection")]
    ExperimentSelection,
    #[serde(rename = "experiment:locked_test")]
    ExperimentLockedTest,
    #[serde(rename = "candidate:decide")]
    CandidateDecide,
    #[serde(rename = "report:generate")]
    ReportGenerate,
}

impl Capability {
    /// Returns the stable tool capability name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ResearchGetContext => "research:get_context",
            Self::CatalogReadSummary => "catalog:read_summary",
            Self::MemorySearch => "memory:search",
            Self::CandidateCompile => "candidate:compile",
            Self::MiningOptimize => "mining:optimize",
            Self::MiningAnalyze => "mining:analyze",
            Self::MiningFitModel => "mining:fit_model",
            Self::HftReplay => "hft:replay",
            Self::HftSimulate => "hft:simulate",
            Self::ExperimentScreen => "experiment:screen",
            Self::ExperimentSelection => "experiment:selection",
            Self::ExperimentLockedTest => "experiment:locked_test",
            Self::CandidateDecide => "candidate:decide",
            Self::ReportGenerate => "report:generate",
        }
    }
}

/// Immutable limits and capabilities for one policy snapshot.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyConfig {
    pub policy_hash: ContentHash,
    pub capabilities: BTreeSet<Capability>,
    pub selection: AccessLimits,
    pub locked_test: AccessLimits,
}

/// Opaque bearer token. Its payload cannot be modified without invalidating the keyed hash.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CapabilityToken(String);

impl CapabilityToken {
    /// Returns the opaque wire value.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Constructs an untrusted wire token for verification at a service boundary.
    pub fn from_untrusted(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TokenPayload {
    run_id: ObjectId,
    policy_hash: ContentHash,
    capabilities: BTreeSet<Capability>,
    nonce: ObjectId,
}

/// Verified authorization facts returned by the policy engine.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedCapabilities {
    pub run_id: ObjectId,
    pub capabilities: BTreeSet<Capability>,
}

/// Process-local policy engine. Restarting it intentionally invalidates old capabilities.
#[derive(Clone, Debug)]
pub struct PolicyEngine {
    config: PolicyConfig,
    signing_key: [u8; 32],
}

impl PolicyEngine {
    /// Creates a policy engine with a fresh process-local signing key.
    pub fn new(config: PolicyConfig) -> Self {
        let seed = ObjectId::new().to_string();
        let signing_key = *blake3::hash(seed.as_bytes()).as_bytes();
        Self {
            config,
            signing_key,
        }
    }

    /// Returns the immutable policy snapshot.
    pub const fn config(&self) -> &PolicyConfig {
        &self.config
    }

    /// Mints a run-scoped subset of configured capabilities.
    ///
    /// # Errors
    ///
    /// Returns an error if the requested set exceeds policy or canonical encoding fails.
    pub fn mint(
        &self,
        run_id: ObjectId,
        requested: &BTreeSet<Capability>,
    ) -> Result<CapabilityToken, PolicyError> {
        if !requested.is_subset(&self.config.capabilities) {
            return Err(PolicyError::CapabilityNotConfigured);
        }
        let payload = TokenPayload {
            run_id,
            policy_hash: self.config.policy_hash,
            capabilities: requested.clone(),
            nonce: ObjectId::new(),
        };
        let bytes = canonical_json_bytes(&payload)?;
        let signature = blake3::keyed_hash(&self.signing_key, &bytes);
        Ok(CapabilityToken(format!(
            "{}.{}",
            hex::encode(bytes),
            hex::encode(signature.as_bytes())
        )))
    }

    /// Verifies integrity, run ownership, policy identity, and one required capability.
    ///
    /// # Errors
    ///
    /// Returns an error for malformed/tampered tokens or missing authorization.
    pub fn verify(
        &self,
        token: &CapabilityToken,
        run_id: ObjectId,
        required: Capability,
    ) -> Result<VerifiedCapabilities, PolicyError> {
        let (payload, signature) = token.0.split_once('.').ok_or(PolicyError::MalformedToken)?;
        let payload = hex::decode(payload).map_err(|_| PolicyError::MalformedToken)?;
        let signature = hex::decode(signature).map_err(|_| PolicyError::MalformedToken)?;
        let expected = blake3::keyed_hash(&self.signing_key, &payload);
        if signature.as_slice() != expected.as_bytes() {
            return Err(PolicyError::InvalidSignature);
        }
        let payload: TokenPayload = serde_json::from_slice(&payload)?;
        if payload.run_id != run_id {
            return Err(PolicyError::RunMismatch);
        }
        if payload.policy_hash != self.config.policy_hash {
            return Err(PolicyError::PolicyMismatch);
        }
        if !payload.capabilities.contains(&required) {
            return Err(PolicyError::CapabilityDenied(required.as_str()));
        }
        Ok(VerifiedCapabilities {
            run_id,
            capabilities: payload.capabilities,
        })
    }

    /// Converts a verified token to the Experiment Service authorization boundary.
    ///
    /// # Errors
    ///
    /// Returns an error if the requested split capability is not present.
    pub fn experiment_grant(
        &self,
        token: &CapabilityToken,
        run_id: ObjectId,
        view: EvaluationView,
        actor: impl Into<String>,
    ) -> Result<AccessGrant, PolicyError> {
        let required = match view {
            EvaluationView::Exploration => Capability::ExperimentScreen,
            EvaluationView::Selection => Capability::ExperimentSelection,
            EvaluationView::LockedTest => Capability::ExperimentLockedTest,
        };
        self.verify(token, run_id, required)?;
        Ok(AccessGrant {
            actor: actor.into(),
            capabilities: BTreeSet::from([match view {
                EvaluationView::Exploration => ExperimentCapability::ExperimentScreen,
                EvaluationView::Selection => ExperimentCapability::ExperimentSelection,
                EvaluationView::LockedTest => ExperimentCapability::ExperimentLockedTest,
            }]),
            selection: self.config.selection,
            locked_test: self.config.locked_test,
        })
    }
}

/// Evidence view after split-specific visibility filtering.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct VisibleEvidence {
    pub view: EvaluationView,
    pub coverage: f64,
    pub metrics: Vec<MetricResult>,
    pub hard_gates: Vec<GateResult>,
    pub warnings: Vec<String>,
    pub evidence_hash: ContentHash,
}

/// Applies the fixed split visibility policy without changing underlying Evidence.
pub fn filter_evidence(evidence: &EvidenceBundle) -> VisibleEvidence {
    let metrics = match evidence.view {
        EvaluationView::Exploration => evidence.metrics.clone(),
        EvaluationView::Selection => evidence
            .metrics
            .iter()
            .cloned()
            .map(|mut metric| {
                metric.stderr = None;
                metric
            })
            .collect(),
        EvaluationView::LockedTest => evidence
            .metrics
            .iter()
            .filter(|metric| metric.metric_id == "coverage@1")
            .cloned()
            .collect(),
    };
    VisibleEvidence {
        view: evidence.view,
        coverage: evidence.coverage,
        metrics,
        hard_gates: evidence.hard_gates.clone(),
        warnings: evidence.warnings.clone(),
        evidence_hash: evidence.evidence_hash,
    }
}

/// Promotion-gate verdict derived only from executor facts.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PromotionVerdict {
    pub passed: bool,
    pub failed_gates: Vec<String>,
}

/// Requires every hard gate to pass and all reported metrics to be valid.
pub fn promotion_verdict(evidence: &EvidenceBundle) -> PromotionVerdict {
    let mut failed_gates = evidence
        .hard_gates
        .iter()
        .filter(|gate| !gate.passed)
        .map(|gate| gate.metric.clone())
        .collect::<Vec<_>>();
    failed_gates.extend(
        evidence
            .metrics
            .iter()
            .filter(|metric| !metric.valid)
            .map(|metric| format!("{}:invalid", metric.metric_id)),
    );
    failed_gates.sort();
    failed_gates.dedup();
    PromotionVerdict {
        passed: failed_gates.is_empty(),
        failed_gates,
    }
}

/// Candidate dimensions used without collapsing policy to a gameable scalar score.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ParetoCandidate {
    pub candidate_id: ObjectId,
    pub predictive_power: f64,
    pub stability: f64,
    pub turnover: Option<f64>,
    pub cost: Option<f64>,
    pub capacity: Option<f64>,
    pub novelty: Option<f64>,
    pub complexity: f64,
}

/// Returns deterministic non-dominated candidates using explicit, non-scalarized dimensions.
pub fn pareto_frontier(candidates: &[ParetoCandidate]) -> Vec<ObjectId> {
    let mut frontier = candidates
        .iter()
        .filter(|candidate| {
            !candidates.iter().any(|other| {
                other.candidate_id != candidate.candidate_id && dominates(other, candidate)
            })
        })
        .map(|candidate| candidate.candidate_id)
        .collect::<Vec<_>>();
    frontier.sort();
    frontier
}

fn dominates(left: &ParetoCandidate, right: &ParetoCandidate) -> bool {
    let no_worse = left.predictive_power >= right.predictive_power
        && left.stability >= right.stability
        && minimize(left.turnover) <= minimize(right.turnover)
        && minimize(left.cost) <= minimize(right.cost)
        && maximize(left.capacity) >= maximize(right.capacity)
        && maximize(left.novelty) >= maximize(right.novelty)
        && left.complexity <= right.complexity;
    let strictly_better = left.predictive_power > right.predictive_power
        || left.stability > right.stability
        || minimize(left.turnover) < minimize(right.turnover)
        || minimize(left.cost) < minimize(right.cost)
        || maximize(left.capacity) > maximize(right.capacity)
        || maximize(left.novelty) > maximize(right.novelty)
        || left.complexity < right.complexity;
    no_worse && strictly_better
}

fn minimize(value: Option<f64>) -> f64 {
    value.unwrap_or(f64::MAX)
}

fn maximize(value: Option<f64>) -> f64 {
    value.unwrap_or(0.0)
}

/// Policy verification failure.
#[derive(Debug, Error)]
pub enum PolicyError {
    #[error("canonical policy encoding failed: {0}")]
    Canonical(#[from] fh_types::CanonicalJsonError),
    #[error("capability token JSON failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("requested capability is not configured")]
    CapabilityNotConfigured,
    #[error("malformed capability token")]
    MalformedToken,
    #[error("capability token signature is invalid")]
    InvalidSignature,
    #[error("capability token belongs to another run")]
    RunMismatch,
    #[error("capability token belongs to another policy")]
    PolicyMismatch,
    #[error("capability '{0}' is denied")]
    CapabilityDenied(&'static str),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn engine() -> PolicyEngine {
        PolicyEngine::new(PolicyConfig {
            policy_hash: ContentHash::digest(b"policy"),
            capabilities: BTreeSet::from([
                Capability::CandidateCompile,
                Capability::ExperimentScreen,
                Capability::ExperimentLockedTest,
            ]),
            selection: AccessLimits::default(),
            locked_test: AccessLimits {
                max_family_accesses: Some(1),
                max_total_accesses: Some(1),
            },
        })
    }

    #[test]
    fn token_is_run_scoped_subset_and_tamper_evident() {
        let engine = engine();
        let run_id = ObjectId::new();
        let token = engine
            .mint(run_id, &BTreeSet::from([Capability::CandidateCompile]))
            .unwrap();
        engine
            .verify(&token, run_id, Capability::CandidateCompile)
            .unwrap();
        assert!(matches!(
            engine.verify(&token, run_id, Capability::ExperimentScreen),
            Err(PolicyError::CapabilityDenied(_))
        ));
        assert!(matches!(
            engine.verify(&token, ObjectId::new(), Capability::CandidateCompile),
            Err(PolicyError::RunMismatch)
        ));
        let mut tampered = token.as_str().as_bytes().to_vec();
        tampered[0] = if tampered[0] == b'0' { b'1' } else { b'0' };
        let tampered = CapabilityToken::from_untrusted(String::from_utf8(tampered).unwrap());
        assert!(
            engine
                .verify(&tampered, run_id, Capability::CandidateCompile)
                .is_err()
        );
    }

    #[test]
    fn pareto_frontier_preserves_tradeoffs() {
        let strong = ObjectId::new();
        let simple = ObjectId::new();
        let dominated = ObjectId::new();
        let frontier = pareto_frontier(&[
            ParetoCandidate {
                candidate_id: strong,
                predictive_power: 0.9,
                stability: 0.8,
                turnover: Some(0.3),
                cost: Some(0.2),
                capacity: Some(100.0),
                novelty: Some(0.6),
                complexity: 10.0,
            },
            ParetoCandidate {
                candidate_id: simple,
                predictive_power: 0.7,
                stability: 0.7,
                turnover: Some(0.3),
                cost: Some(0.2),
                capacity: Some(100.0),
                novelty: Some(0.7),
                complexity: 2.0,
            },
            ParetoCandidate {
                candidate_id: dominated,
                predictive_power: 0.5,
                stability: 0.5,
                turnover: Some(0.5),
                cost: Some(0.4),
                capacity: Some(50.0),
                novelty: Some(0.5),
                complexity: 20.0,
            },
        ]);
        assert!(frontier.contains(&strong));
        assert!(frontier.contains(&simple));
        assert!(!frontier.contains(&dominated));
    }
}
