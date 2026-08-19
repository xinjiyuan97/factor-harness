use std::collections::BTreeMap;

use fh_types::ContentHash;
use serde::{Deserialize, Serialize};

use crate::{MiningError, SearchTrial};

/// Append-only logical state for one optimizer trial.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptState {
    Planned,
    Running,
    Succeeded,
    Failed,
    Pruned,
}

impl AttemptState {
    const fn terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Pruned)
    }
}

/// One parameter-search attempt, including failed/pruned trials and selection accounting.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AttemptRecord {
    pub trial_id: ContentHash,
    pub factor_spec_hash: ContentHash,
    pub rung: u32,
    pub resource: u32,
    pub selection_attempt: bool,
    pub state: AttemptState,
    pub objective: Option<f64>,
    pub raw_p_value: Option<f64>,
}

/// Bonferroni facts computed from the complete family ledger.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MultipleTestingSummary {
    pub family_fingerprint: ContentHash,
    pub family_wise_alpha: f64,
    pub registered_attempts: u64,
    pub selection_attempts: u64,
    pub tested_attempts: u64,
    pub adjusted_alpha: f64,
    pub adjusted_p_values: BTreeMap<ContentHash, f64>,
}

/// In-memory deterministic ledger model. Persistence adapters can store this as one governed fact.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AttemptLedger {
    pub schema_version: String,
    pub family_fingerprint: ContentHash,
    pub family_wise_alpha: f64,
    pub attempts: BTreeMap<ContentHash, AttemptRecord>,
}

impl AttemptLedger {
    /// Creates an empty family ledger.
    ///
    /// # Errors
    ///
    /// Returns an error unless alpha is finite and in `(0, 1)`.
    pub fn new(
        family_fingerprint: ContentHash,
        family_wise_alpha: f64,
    ) -> Result<Self, MiningError> {
        if !family_wise_alpha.is_finite() || !(0.0..1.0).contains(&family_wise_alpha) {
            return Err(MiningError::InvalidAlpha);
        }
        Ok(Self {
            schema_version: "1.0".to_owned(),
            family_fingerprint,
            family_wise_alpha,
            attempts: BTreeMap::new(),
        })
    }

    /// Registers a generated trial before execution.
    ///
    /// # Errors
    ///
    /// Returns an error for another family or a duplicate trial ID.
    pub fn register(
        &mut self,
        trial: &SearchTrial,
        selection_attempt: bool,
    ) -> Result<(), MiningError> {
        if trial.family_fingerprint != self.family_fingerprint {
            return Err(MiningError::ForeignTrial);
        }
        if self.attempts.contains_key(&trial.trial_id) {
            return Err(MiningError::DuplicateAttempt(trial.trial_id));
        }
        self.attempts.insert(
            trial.trial_id,
            AttemptRecord {
                trial_id: trial.trial_id,
                factor_spec_hash: trial.factor_spec_hash,
                rung: trial.rung,
                resource: trial.resource,
                selection_attempt,
                state: AttemptState::Planned,
                objective: None,
                raw_p_value: None,
            },
        );
        Ok(())
    }

    /// Moves a planned attempt to running.
    ///
    /// # Errors
    ///
    /// Returns an error for unknown or non-planned attempts.
    pub fn start(&mut self, trial_id: ContentHash) -> Result<(), MiningError> {
        let attempt = self
            .attempts
            .get_mut(&trial_id)
            .ok_or(MiningError::UnknownAttempt(trial_id))?;
        if attempt.state != AttemptState::Planned {
            return Err(MiningError::TerminalAttempt(trial_id));
        }
        attempt.state = AttemptState::Running;
        Ok(())
    }

    /// Records a successful terminal result and optional raw p-value.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid values, unknown trials, or repeated completion.
    pub fn succeed(
        &mut self,
        trial_id: ContentHash,
        objective: f64,
        raw_p_value: Option<f64>,
    ) -> Result<(), MiningError> {
        if !objective.is_finite() {
            return Err(MiningError::NonFiniteObjective);
        }
        if raw_p_value.is_some_and(|value| !value.is_finite() || !(0.0..=1.0).contains(&value)) {
            return Err(MiningError::InvalidPValue);
        }
        let attempt = self.running(trial_id)?;
        attempt.state = AttemptState::Succeeded;
        attempt.objective = Some(objective);
        attempt.raw_p_value = raw_p_value;
        Ok(())
    }

    /// Records a failed terminal attempt; it remains in family accounting.
    ///
    /// # Errors
    ///
    /// Returns an error for unknown or non-running attempts.
    pub fn fail(&mut self, trial_id: ContentHash) -> Result<(), MiningError> {
        self.running(trial_id)?.state = AttemptState::Failed;
        Ok(())
    }

    /// Records a policy-pruned terminal attempt; it remains in family accounting.
    ///
    /// # Errors
    ///
    /// Returns an error for unknown or already terminal attempts.
    pub fn prune(&mut self, trial_id: ContentHash) -> Result<(), MiningError> {
        let attempt = self
            .attempts
            .get_mut(&trial_id)
            .ok_or(MiningError::UnknownAttempt(trial_id))?;
        if attempt.state.terminal() {
            return Err(MiningError::TerminalAttempt(trial_id));
        }
        attempt.state = AttemptState::Pruned;
        Ok(())
    }

    /// Computes conservative Bonferroni adjustment from all registered selection attempts.
    #[must_use]
    pub fn multiple_testing_summary(&self) -> MultipleTestingSummary {
        let selection_count = self
            .attempts
            .values()
            .filter(|attempt| attempt.selection_attempt)
            .count();
        let denominator = u32::try_from(selection_count.max(1)).unwrap_or(u32::MAX);
        let adjusted_p_values = self
            .attempts
            .values()
            .filter(|attempt| attempt.selection_attempt)
            .filter_map(|attempt| {
                attempt
                    .raw_p_value
                    .map(|value| (attempt.trial_id, (value * f64::from(denominator)).min(1.0)))
            })
            .collect();
        MultipleTestingSummary {
            family_fingerprint: self.family_fingerprint,
            family_wise_alpha: self.family_wise_alpha,
            registered_attempts: u64::try_from(self.attempts.len()).unwrap_or(u64::MAX),
            selection_attempts: u64::try_from(selection_count).unwrap_or(u64::MAX),
            tested_attempts: u64::try_from(
                self.attempts
                    .values()
                    .filter(|attempt| attempt.raw_p_value.is_some())
                    .count(),
            )
            .unwrap_or(u64::MAX),
            adjusted_alpha: self.family_wise_alpha / f64::from(denominator),
            adjusted_p_values,
        }
    }

    fn running(&mut self, trial_id: ContentHash) -> Result<&mut AttemptRecord, MiningError> {
        let attempt = self
            .attempts
            .get_mut(&trial_id)
            .ok_or(MiningError::UnknownAttempt(trial_id))?;
        if attempt.state != AttemptState::Running {
            return Err(MiningError::TerminalAttempt(trial_id));
        }
        Ok(attempt)
    }
}
