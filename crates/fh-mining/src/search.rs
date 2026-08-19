use std::collections::{BTreeMap, BTreeSet};

use fh_ir::{DurationValue, FactorSpec, Parameter};
use fh_types::{ContentHash, hash_canonical_json};
use serde::{Deserialize, Serialize};

use crate::{MiningError, factor_family_fingerprint};

/// A finite, typed parameter domain. Finite domains keep every generated trial enumerable.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ParameterDomain {
    Bool { values: Vec<bool> },
    Int { values: Vec<i64> },
    Float { values: Vec<f64> },
    String { values: Vec<String> },
    Duration { values: Vec<DurationValue> },
}

impl ParameterDomain {
    fn kind(&self) -> &'static str {
        match self {
            Self::Bool { .. } => "bool",
            Self::Int { .. } => "int",
            Self::Float { .. } => "float",
            Self::String { .. } => "string",
            Self::Duration { .. } => "duration",
        }
    }

    fn parameters(&self) -> Vec<Parameter> {
        match self {
            Self::Bool { values } => values.iter().copied().map(Parameter::Bool).collect(),
            Self::Int { values } => values.iter().copied().map(Parameter::Int).collect(),
            Self::Float { values } => values.iter().copied().map(Parameter::Float).collect(),
            Self::String { values } => values.iter().cloned().map(Parameter::String).collect(),
            Self::Duration { values } => values.iter().copied().map(Parameter::Duration).collect(),
        }
    }
}

/// Deterministic search strategy. Random strategies use a specified stable seed.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SearchStrategy {
    Grid,
    Random {
        seed: u64,
    },
    SuccessiveHalving {
        seed: u64,
        reduction_factor: u32,
        min_resource: u32,
        max_resource: u32,
    },
}

/// Governed parameter search request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchPlan {
    pub schema_version: String,
    pub strategy: SearchStrategy,
    pub domains: BTreeMap<String, ParameterDomain>,
    pub max_trials: usize,
}

/// One immutable optimizer trial. The full generated `FactorSpec` is retained for lineage.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SearchTrial {
    pub trial_id: ContentHash,
    pub family_fingerprint: ContentHash,
    pub factor_spec_hash: ContentHash,
    pub parameters: BTreeMap<String, Parameter>,
    pub rung: u32,
    pub resource: u32,
    pub factor_spec: FactorSpec,
}

impl SearchTrial {
    /// Verifies immutable trial/spec/family identity for persistence boundaries.
    ///
    /// # Errors
    ///
    /// Returns an error if the trial was modified or belongs to a different family/plan.
    pub fn verify(
        &self,
        plan_hash: ContentHash,
        family_fingerprint: ContentHash,
    ) -> Result<(), MiningError> {
        let actual_family = factor_family_fingerprint(&serde_json::to_value(&self.factor_spec)?)?;
        if self.family_fingerprint != family_fingerprint
            || actual_family != family_fingerprint
            || self.factor_spec.semantic_hash()? != self.factor_spec_hash
            || self.factor_spec.parameters != self.parameters
            || trial_identity(self, plan_hash)? != self.trial_id
        {
            return Err(MiningError::SearchBatchMismatch);
        }
        Ok(())
    }
}

/// Initial or advanced search output.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SearchBatch {
    pub plan_hash: ContentHash,
    pub family_fingerprint: ContentHash,
    pub search_space_size: u64,
    pub trials: Vec<SearchTrial>,
}

impl SearchBatch {
    /// Verifies plan, family, `FactorSpec`, and trial identities before persistence/execution.
    ///
    /// # Errors
    ///
    /// Returns an error if any generated trial was modified or belongs to another plan/family.
    pub fn verify(&self, plan: &SearchPlan) -> Result<(), MiningError> {
        let plan_hash = hash_canonical_json(plan)?;
        if plan_hash != self.plan_hash || self.trials.len() > plan.max_trials {
            return Err(MiningError::SearchBatchMismatch);
        }
        let mut identities = BTreeSet::new();
        let mut ordered = self.trials.clone();
        ordered.sort_by_key(|trial| trial.trial_id);
        if ordered != self.trials {
            return Err(MiningError::SearchBatchMismatch);
        }
        for trial in &self.trials {
            if trial.verify(plan_hash, self.family_fingerprint).is_err()
                || !identities.insert(trial.trial_id)
            {
                return Err(MiningError::SearchBatchMismatch);
            }
        }
        Ok(())
    }
}

/// A terminal score supplied to successive halving by the deterministic evaluator.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CompletedTrial {
    pub trial: SearchTrial,
    pub objective: f64,
}

/// Deterministic parameter optimizer. It proposes; Experiment Service remains execution authority.
#[derive(Clone, Copy, Debug, Default)]
pub struct ParameterOptimizer;

impl ParameterOptimizer {
    /// Produces the first search batch without executing or silently dropping any trial.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid domains, mismatched parameter types, or identity failures.
    pub fn propose(
        &self,
        base: &FactorSpec,
        plan: &SearchPlan,
    ) -> Result<SearchBatch, MiningError> {
        validate_plan(base, plan)?;
        let plan_hash = hash_canonical_json(plan)?;
        let family_fingerprint = factor_family_fingerprint(&serde_json::to_value(base)?)?;
        let domains = plan
            .domains
            .iter()
            .map(|(name, domain)| (name.clone(), domain.parameters()))
            .collect::<Vec<_>>();
        let search_space_size = domains.iter().try_fold(1_u64, |size, (_, values)| {
            size.checked_mul(
                u64::try_from(values.len()).map_err(|_| MiningError::SearchSpaceOverflow)?,
            )
            .ok_or(MiningError::SearchSpaceOverflow)
        })?;
        let requested = u64::try_from(plan.max_trials)
            .map_err(|_| MiningError::SearchSpaceOverflow)?
            .min(search_space_size);
        let indices = selected_indices(&plan.strategy, search_space_size, requested);
        let (rung, resource) = match plan.strategy {
            SearchStrategy::SuccessiveHalving { min_resource, .. } => (0, min_resource),
            SearchStrategy::Grid | SearchStrategy::Random { .. } => (0, 1),
        };
        let mut trials = indices
            .into_iter()
            .map(|index| {
                build_trial(
                    base,
                    &domains,
                    index,
                    family_fingerprint,
                    plan_hash,
                    rung,
                    resource,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        trials.sort_by_key(|trial| trial.trial_id);
        Ok(SearchBatch {
            plan_hash,
            family_fingerprint,
            search_space_size,
            trials,
        })
    }

    /// Selects the next successive-halving rung by objective, with trial identity as tie-breaker.
    ///
    /// # Errors
    ///
    /// Returns an error for non-halving plans, foreign/mixed-rung trials, or non-finite scores.
    pub fn advance(
        &self,
        plan: &SearchPlan,
        completed: &[CompletedTrial],
    ) -> Result<Vec<SearchTrial>, MiningError> {
        let SearchStrategy::SuccessiveHalving {
            reduction_factor,
            min_resource,
            max_resource,
            ..
        } = plan.strategy
        else {
            return Err(MiningError::ForeignTrial);
        };
        if completed.is_empty() {
            return Ok(Vec::new());
        }
        let plan_hash = hash_canonical_json(plan)?;
        let first = &completed[0].trial;
        if first.resource < min_resource || first.resource > max_resource {
            return Err(MiningError::ForeignTrial);
        }
        for result in completed {
            if !result.objective.is_finite()
                || result.trial.rung != first.rung
                || result.trial.resource != first.resource
                || trial_identity(&result.trial, plan_hash)? != result.trial.trial_id
            {
                return Err(if result.objective.is_finite() {
                    MiningError::ForeignTrial
                } else {
                    MiningError::NonFiniteObjective
                });
            }
        }
        if first.resource == max_resource {
            return Ok(Vec::new());
        }
        let next_resource = first
            .resource
            .saturating_mul(reduction_factor)
            .min(max_resource);
        let divisor =
            usize::try_from(reduction_factor).map_err(|_| MiningError::InvalidReductionFactor)?;
        let keep = completed.len().div_ceil(divisor).max(1);
        let mut ranked = completed.to_vec();
        ranked.sort_by(|left, right| {
            right
                .objective
                .total_cmp(&left.objective)
                .then_with(|| left.trial.trial_id.cmp(&right.trial.trial_id))
        });
        ranked
            .into_iter()
            .take(keep)
            .map(|result| {
                let mut trial = result.trial;
                trial.rung = trial.rung.saturating_add(1);
                trial.resource = next_resource;
                trial.trial_id = trial_identity(&trial, plan_hash)?;
                Ok(trial)
            })
            .collect()
    }
}

fn validate_plan(base: &FactorSpec, plan: &SearchPlan) -> Result<(), MiningError> {
    if plan.schema_version != "1.0" {
        return Err(MiningError::UnsupportedVersion(plan.schema_version.clone()));
    }
    if plan.max_trials == 0 {
        return Err(MiningError::ZeroTrials);
    }
    base.validate()?;
    if let SearchStrategy::SuccessiveHalving {
        reduction_factor,
        min_resource,
        max_resource,
        ..
    } = plan.strategy
    {
        if reduction_factor < 2 {
            return Err(MiningError::InvalidReductionFactor);
        }
        if min_resource == 0 || max_resource < min_resource {
            return Err(MiningError::InvalidResourceBounds);
        }
    }
    for (name, domain) in &plan.domains {
        let parameter = base
            .parameters
            .get(name)
            .ok_or_else(|| MiningError::UnknownParameter(name.clone()))?;
        let values = domain.parameters();
        if values.is_empty() {
            return Err(MiningError::EmptyDomain(name.clone()));
        }
        if matches!(domain, ParameterDomain::Float { values } if values.iter().any(|value| !value.is_finite()))
        {
            return Err(MiningError::NonFiniteDomain(name.clone()));
        }
        let expected = parameter_kind(parameter);
        if expected != domain.kind() {
            return Err(MiningError::ParameterTypeMismatch {
                name: name.clone(),
                expected,
                actual: domain.kind(),
            });
        }
        let identities = values
            .iter()
            .map(hash_canonical_json)
            .collect::<Result<BTreeSet<_>, _>>()?;
        if identities.len() != values.len() {
            return Err(MiningError::DuplicateDomainValue(name.clone()));
        }
    }
    Ok(())
}

const fn parameter_kind(parameter: &Parameter) -> &'static str {
    match parameter {
        Parameter::Bool(_) => "bool",
        Parameter::Int(_) => "int",
        Parameter::Float(_) => "float",
        Parameter::String(_) => "string",
        Parameter::Duration(_) => "duration",
    }
}

fn selected_indices(strategy: &SearchStrategy, space: u64, requested: u64) -> Vec<u64> {
    match strategy {
        SearchStrategy::Grid => (0..requested).collect(),
        SearchStrategy::Random { seed } | SearchStrategy::SuccessiveHalving { seed, .. } => {
            let mut state = *seed;
            let mut selected = BTreeSet::new();
            while u64::try_from(selected.len()).unwrap_or(u64::MAX) < requested {
                selected.insert(splitmix64(&mut state) % space);
            }
            selected.into_iter().collect()
        }
    }
}

fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut value = *state;
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

#[allow(clippy::too_many_arguments)]
fn build_trial(
    base: &FactorSpec,
    domains: &[(String, Vec<Parameter>)],
    mut index: u64,
    family_fingerprint: ContentHash,
    plan_hash: ContentHash,
    rung: u32,
    resource: u32,
) -> Result<SearchTrial, MiningError> {
    let mut parameters = base.parameters.clone();
    for (name, values) in domains.iter().rev() {
        let cardinality =
            u64::try_from(values.len()).map_err(|_| MiningError::SearchSpaceOverflow)?;
        let selected =
            usize::try_from(index % cardinality).map_err(|_| MiningError::SearchSpaceOverflow)?;
        parameters.insert(name.clone(), values[selected].clone());
        index /= cardinality;
    }
    let mut factor_spec = base.clone();
    factor_spec.parameters.clone_from(&parameters);
    factor_spec.validate()?;
    let factor_spec_hash = factor_spec.semantic_hash()?;
    let mut trial = SearchTrial {
        trial_id: ContentHash::digest(b"staged-mining-trial"),
        family_fingerprint,
        factor_spec_hash,
        parameters,
        rung,
        resource,
        factor_spec,
    };
    trial.trial_id = trial_identity(&trial, plan_hash)?;
    Ok(trial)
}

fn trial_identity(trial: &SearchTrial, plan_hash: ContentHash) -> Result<ContentHash, MiningError> {
    Ok(hash_canonical_json(&serde_json::json!({
        "plan_hash": plan_hash,
        "family_fingerprint": trial.family_fingerprint,
        "factor_spec_hash": trial.factor_spec_hash,
        "parameters": trial.parameters,
        "rung": trial.rung,
        "resource": trial.resource,
    }))?)
}
