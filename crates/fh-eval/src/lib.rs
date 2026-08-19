//! Governed split plans and deterministic factor/label evaluation.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use fh_ir::ResourceRef;
use fh_labels::LabelValue;
use fh_types::{CanonicalJsonError, ContentHash, TimestampNs, hash_canonical_json};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use serde_json::Value;
use thiserror::Error;
use time::{Date, Duration, Month};

/// ISO calendar date with strict wire encoding.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DateValue(Date);

impl DateValue {
    /// Parses `YYYY-MM-DD`.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid syntax or calendar dates.
    pub fn parse(value: &str) -> Result<Self, EvalError> {
        let mut pieces = value.split('-');
        let year = pieces
            .next()
            .and_then(|value| value.parse::<i32>().ok())
            .ok_or_else(|| EvalError::InvalidDate(value.to_owned()))?;
        let month = pieces
            .next()
            .and_then(|value| value.parse::<u8>().ok())
            .and_then(|value| Month::try_from(value).ok())
            .ok_or_else(|| EvalError::InvalidDate(value.to_owned()))?;
        let day = pieces
            .next()
            .and_then(|value| value.parse::<u8>().ok())
            .ok_or_else(|| EvalError::InvalidDate(value.to_owned()))?;
        if pieces.next().is_some() {
            return Err(EvalError::InvalidDate(value.to_owned()));
        }
        Date::from_calendar_date(year, month, day)
            .map(Self)
            .map_err(|_| EvalError::InvalidDate(value.to_owned()))
    }

    /// Creates from Arrow Date32 days since Unix epoch.
    ///
    /// # Errors
    ///
    /// Returns an error when the day is outside the supported date range.
    pub fn from_date32(days: i32) -> Result<Self, EvalError> {
        Date::from_julian_day(
            2_440_588_i32
                .checked_add(days)
                .ok_or(EvalError::DateOverflow)?,
        )
        .map(Self)
        .map_err(|_| EvalError::DateOverflow)
    }

    /// Converts to Arrow Date32 days since Unix epoch.
    #[must_use]
    pub fn date32(self) -> i32 {
        self.0.to_julian_day() - 2_440_588
    }

    fn add_days(self, days: i64) -> Result<Self, EvalError> {
        self.0
            .checked_add(Duration::days(days))
            .map(Self)
            .ok_or(EvalError::DateOverflow)
    }
}

impl fmt::Display for DateValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl Serialize for DateValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for DateValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::parse(&String::deserialize(deserializer)?).map_err(de::Error::custom)
    }
}

/// Non-zero trading-day duration such as `5trading_days`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct TradingDays(String);

impl TradingDays {
    /// Parses the canonical trading-day duration.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid or zero durations.
    pub fn parse(value: &str) -> Result<Self, EvalError> {
        let amount = value
            .strip_suffix("trading_days")
            .and_then(|value| value.parse::<u32>().ok())
            .filter(|value| *value > 0)
            .ok_or_else(|| EvalError::InvalidTradingDays(value.to_owned()))?;
        Ok(Self(format!("{amount}trading_days")))
    }

    /// Returns the integer count.
    #[must_use]
    pub fn days(&self) -> u32 {
        self.0
            .strip_suffix("trading_days")
            .and_then(|value| value.parse().ok())
            .unwrap_or_default()
    }
}

impl<'de> Deserialize<'de> for TradingDays {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::parse(&String::deserialize(deserializer)?).map_err(de::Error::custom)
    }
}

/// Immutable, policy-owned split plan.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SplitPlan {
    pub schema_version: String,
    pub name: String,
    pub calendar_ref: ResourceRef,
    pub segments: SplitSegments,
    pub walk_forward: WalkForward,
    pub purge: TradingDays,
    pub embargo: TradingDays,
}

impl SplitPlan {
    /// Parses and validates strict `SplitPlan` JSON.
    ///
    /// # Errors
    ///
    /// Returns an error for malformed JSON or invalid split semantics.
    pub fn parse_json(source: &str) -> Result<Self, EvalError> {
        let plan: Self = serde_json::from_str(source)?;
        plan.validate()?;
        Ok(plan)
    }

    /// Validates ranges, overlap, and supported version.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid ranges or overlapping split segments.
    pub fn validate(&self) -> Result<(), EvalError> {
        if self.schema_version != "1.0" {
            return Err(EvalError::UnsupportedSplitVersion(
                self.schema_version.clone(),
            ));
        }
        let mut all = Vec::new();
        for (view, segment) in self.segments.entries() {
            if segment.ranges.is_empty() {
                return Err(EvalError::EmptySegment(view));
            }
            for range in &segment.ranges {
                if range.start >= range.end {
                    return Err(EvalError::InvalidDateRange);
                }
                all.push((range.start, range.end, view));
            }
        }
        all.sort_by_key(|range| range.0);
        for pair in all.windows(2) {
            if pair[1].0 < pair[0].1 {
                return Err(EvalError::OverlappingSegments(pair[0].2, pair[1].2));
            }
        }
        Ok(())
    }

    /// Classifies a sample with explicit embargo and label-horizon purge.
    ///
    /// # Errors
    ///
    /// Returns an error if date arithmetic overflows.
    pub fn classify(
        &self,
        view: EvaluationView,
        observation: DateValue,
        horizon_end: DateValue,
    ) -> Result<SampleSplitStatus, EvalError> {
        let segment = self.segments.get(view);
        for range in &segment.ranges {
            if observation < range.start || observation >= range.end {
                continue;
            }
            let embargo_end = range.start.add_days(i64::from(self.embargo.days()))?;
            if observation < embargo_end {
                return Ok(SampleSplitStatus::Embargoed);
            }
            let purge_start = range.end.add_days(-i64::from(self.purge.days()))?;
            if observation >= purge_start || horizon_end >= range.end {
                return Ok(SampleSplitStatus::Purged);
            }
            return Ok(SampleSplitStatus::Included);
        }
        Ok(SampleSplitStatus::Outside)
    }

    /// Computes the plan content identity.
    ///
    /// # Errors
    ///
    /// Returns an error if canonical hashing fails.
    pub fn content_hash(&self) -> Result<ContentHash, EvalError> {
        hash_canonical_json(self).map_err(EvalError::Canonical)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SplitSegments {
    pub exploration: SplitSegment,
    pub selection: SplitSegment,
    pub locked_test: SplitSegment,
}

impl SplitSegments {
    fn get(&self, view: EvaluationView) -> &SplitSegment {
        match view {
            EvaluationView::Exploration => &self.exploration,
            EvaluationView::Selection => &self.selection,
            EvaluationView::LockedTest => &self.locked_test,
        }
    }

    fn entries(&self) -> [(EvaluationView, &SplitSegment); 3] {
        [
            (EvaluationView::Exploration, &self.exploration),
            (EvaluationView::Selection, &self.selection),
            (EvaluationView::LockedTest, &self.locked_test),
        ]
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SplitSegment {
    pub ranges: Vec<DateRange>,
    pub visibility: MetricVisibility,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_family_accesses: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_total_accesses: Option<u32>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DateRange {
    pub start: DateValue,
    pub end: DateValue,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetricVisibility {
    FullMetrics,
    PolicyFiltered,
    ReleaseSummary,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WalkForward {
    pub enabled: bool,
    pub train_duration: TradingDays,
    pub validation_duration: TradingDays,
    pub step: TradingDays,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvaluationView {
    Exploration,
    Selection,
    LockedTest,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SampleSplitStatus {
    Included,
    Purged,
    Embargoed,
    Outside,
}

/// Locked evaluation recipe.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvaluationPlan {
    pub schema_version: String,
    pub name: String,
    pub label_spec_ref: ResourceRef,
    pub sample_policy: SamplePolicy,
    pub metrics: Vec<MetricSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub robustness: Option<RobustnessPlan>,
    #[serde(default)]
    pub hard_gates: Vec<HardGate>,
}

impl EvaluationPlan {
    /// Parses and validates strict `EvaluationPlan` JSON.
    ///
    /// # Errors
    ///
    /// Returns an error for malformed JSON or invalid evaluation semantics.
    pub fn parse_json(source: &str) -> Result<Self, EvalError> {
        let plan: Self = serde_json::from_str(source)?;
        plan.validate()?;
        Ok(plan)
    }

    /// Validates metric identities and sample thresholds.
    ///
    /// # Errors
    ///
    /// Returns an error for unsupported versions/metrics or invalid thresholds.
    pub fn validate(&self) -> Result<(), EvalError> {
        if self.schema_version != "1.0" {
            return Err(EvalError::UnsupportedEvaluationVersion(
                self.schema_version.clone(),
            ));
        }
        if !(0.0..=1.0).contains(&self.sample_policy.minimum_coverage)
            || !self.sample_policy.minimum_coverage.is_finite()
        {
            return Err(EvalError::InvalidCoverageThreshold);
        }
        let mut metrics = BTreeSet::new();
        for metric in &self.metrics {
            if !supported_metric(&metric.id) {
                return Err(EvalError::UnknownMetric(metric.id.clone()));
            }
            if !metrics.insert(metric.id.as_str()) {
                return Err(EvalError::DuplicateMetric(metric.id.clone()));
            }
        }
        Ok(())
    }

    /// Computes the plan content identity.
    ///
    /// # Errors
    ///
    /// Returns an error if canonical hashing fails.
    pub fn content_hash(&self) -> Result<ContentHash, EvalError> {
        hash_canonical_json(self).map_err(EvalError::Canonical)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SamplePolicy {
    #[serde(default)]
    pub exclude_quality_flags: Vec<String>,
    pub minimum_coverage: f64,
    pub minimum_samples: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricSpec {
    pub id: String,
    #[serde(default)]
    pub group_by: Vec<String>,
    #[serde(default)]
    pub args: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RobustnessPlan {
    #[serde(default)]
    pub slices: Vec<String>,
    pub parameter_perturbation: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HardGate {
    pub metric: String,
    pub op: GateOperator,
    pub value: Value,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum GateOperator {
    #[serde(rename = ">=")]
    GreaterEqual,
    #[serde(rename = "<=")]
    LessEqual,
    #[serde(rename = ">")]
    Greater,
    #[serde(rename = "<")]
    Less,
    #[serde(rename = "==")]
    Equal,
}

/// Factor observation entering the controlled evaluation boundary.
#[derive(Clone, Debug, PartialEq)]
pub struct FactorObservation {
    pub instrument_id: u64,
    pub observation_time: TimestampNs,
    pub available_at: TimestampNs,
    pub trading_date: DateValue,
    pub value: Option<f64>,
    pub is_valid: bool,
    pub quality_flags: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MetricResult {
    pub metric_id: String,
    pub value: Option<f64>,
    pub sample_count: u64,
    pub stderr: Option<f64>,
    pub valid: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GateResult {
    pub metric: String,
    pub passed: bool,
}

/// Executor-produced evidence facts before persistence/visibility filtering.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EvidenceBundle {
    pub view: EvaluationView,
    pub attempted_samples: u64,
    pub valid_samples: u64,
    pub coverage: f64,
    pub metrics: Vec<MetricResult>,
    pub hard_gates: Vec<GateResult>,
    pub warnings: Vec<String>,
    pub evidence_hash: ContentHash,
}

impl EvidenceBundle {
    /// Seals trusted executor facts into an immutable supplemental Evidence bundle.
    ///
    /// This constructor is intended for Rust-owned derived analyses (for example novelty or
    /// combination cost), not for Agent input. It validates counts, finite values, metric
    /// identities, and gate references before computing the canonical evidence hash.
    ///
    /// # Errors
    ///
    /// Returns an error for inconsistent/non-finite facts, duplicate metrics, unknown gate
    /// references, or canonical serialization failure.
    pub fn from_executor_facts(
        view: EvaluationView,
        attempted_samples: u64,
        valid_samples: u64,
        coverage: f64,
        metrics: Vec<MetricResult>,
        hard_gates: Vec<GateResult>,
        warnings: Vec<String>,
    ) -> Result<Self, EvalError> {
        if valid_samples > attempted_samples
            || !coverage.is_finite()
            || !(0.0..=1.0).contains(&coverage)
        {
            return Err(EvalError::InvalidEvidenceFacts);
        }
        let mut metric_ids = BTreeSet::new();
        for metric in &metrics {
            if metric.metric_id.is_empty()
                || !metric_ids.insert(metric.metric_id.clone())
                || metric.value.is_some_and(|value| !value.is_finite())
                || metric
                    .stderr
                    .is_some_and(|value| !value.is_finite() || value < 0.0)
                || (metric.valid && metric.value.is_none())
            {
                return Err(EvalError::InvalidEvidenceFacts);
            }
        }
        if hard_gates
            .iter()
            .any(|gate| !metric_ids.contains(&gate.metric))
        {
            return Err(EvalError::InvalidEvidenceFacts);
        }
        let evidence = Self {
            view,
            attempted_samples,
            valid_samples,
            coverage,
            metrics,
            hard_gates,
            warnings,
            evidence_hash: ContentHash::digest(b"staged-evidence"),
        };
        seal_evidence(&evidence)
    }

    /// Verifies that the embedded evidence identity matches its canonical facts.
    ///
    /// # Errors
    ///
    /// Returns an error when serialization/hashing fails or the identity is stale.
    pub fn verify_hash(&self) -> Result<(), EvalError> {
        let actual = evidence_hash(self)?;
        if actual != self.evidence_hash {
            return Err(EvalError::EvidenceHashMismatch {
                expected: self.evidence_hash,
                actual,
            });
        }
        Ok(())
    }
}

/// Deterministic evaluator; this is the only component that aligns factor and label rows.
#[derive(Clone, Copy, Debug, Default)]
pub struct Evaluator;

impl Evaluator {
    /// Evaluates one locked plan and split view.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid plans, duplicate labels, label time reversal, date
    /// overflow, unsupported flags, or evidence hashing failure.
    pub fn evaluate(
        &self,
        plan: &EvaluationPlan,
        split: &SplitPlan,
        view: EvaluationView,
        factors: &[FactorObservation],
        labels: &[LabelValue],
    ) -> Result<EvidenceBundle, EvalError> {
        plan.validate()?;
        split.validate()?;
        let excluded = excluded_mask(&plan.sample_policy.exclude_quality_flags)?;
        let mut label_index = BTreeMap::new();
        for label in labels {
            if label.horizon_end < label.observation_time {
                return Err(EvalError::LabelTimeReversal);
            }
            if label_index
                .insert((label.instrument_id, label.observation_time), label)
                .is_some()
            {
                return Err(EvalError::DuplicateLabel);
            }
        }
        let mut attempted = 0_u64;
        let mut samples = Vec::new();
        for factor in factors {
            let Some(label) = label_index.get(&(factor.instrument_id, factor.observation_time))
            else {
                continue;
            };
            let horizon_date = utc_date(label.horizon_end)?;
            if split.classify(view, factor.trading_date, horizon_date)?
                != SampleSplitStatus::Included
            {
                continue;
            }
            attempted = attempted.checked_add(1).ok_or(EvalError::SampleOverflow)?;
            if !factor.is_valid
                || !label.is_valid
                || factor.quality_flags & excluded != 0
                || factor.value.is_none_or(|value| !value.is_finite())
                || label.value_f64.is_none_or(|value| !value.is_finite())
            {
                continue;
            }
            samples.push((
                factor.instrument_id,
                factor.observation_time,
                factor.value.unwrap_or_default(),
                label.value_f64.unwrap_or_default(),
            ));
        }
        let valid_samples = u64::try_from(samples.len()).map_err(|_| EvalError::SampleOverflow)?;
        let coverage = if attempted == 0 {
            0.0
        } else {
            let valid = u32::try_from(valid_samples).map_err(|_| EvalError::SampleOverflow)?;
            let total = u32::try_from(attempted).map_err(|_| EvalError::SampleOverflow)?;
            f64::from(valid) / f64::from(total)
        };
        let mut metrics = vec![MetricResult {
            metric_id: "coverage@1".to_owned(),
            value: Some(coverage),
            sample_count: attempted,
            stderr: None,
            valid: attempted > 0,
        }];
        for metric in &plan.metrics {
            metrics.push(compute_metric(metric, &samples)?);
        }
        let enough = coverage >= plan.sample_policy.minimum_coverage
            && valid_samples >= plan.sample_policy.minimum_samples;
        let hard_gates = plan
            .hard_gates
            .iter()
            .map(|gate| evaluate_gate(gate, &metrics))
            .collect::<Result<Vec<_>, _>>()?;
        let mut warnings = Vec::new();
        if !enough {
            warnings.push("minimum sample policy not met".to_owned());
        }
        let evidence = EvidenceBundle {
            view,
            attempted_samples: attempted,
            valid_samples,
            coverage,
            metrics,
            hard_gates,
            warnings,
            evidence_hash: ContentHash::digest(b"staged-evidence"),
        };
        seal_evidence(&evidence)
    }
}

fn supported_metric(id: &str) -> bool {
    matches!(
        id,
        "coverage@1"
            | "ic@1"
            | "rank_ic@1"
            | "quantile_return@1"
            | "turnover@1"
            | "subperiod_stability@1"
            | "factor_correlation@1"
    )
}

type Sample = (u64, TimestampNs, f64, f64);

fn compute_metric(metric: &MetricSpec, samples: &[Sample]) -> Result<MetricResult, EvalError> {
    let values = match metric.id.as_str() {
        "coverage@1" | "factor_correlation@1" => None,
        "ic@1" => pearson(samples),
        "rank_ic@1" => rank_ic(samples),
        "quantile_return@1" => quantile_return(samples, &metric.args)?,
        "turnover@1" => turnover(samples),
        "subperiod_stability@1" => subperiod_stability(samples),
        _ => return Err(EvalError::UnknownMetric(metric.id.clone())),
    };
    let count = u64::try_from(samples.len()).map_err(|_| EvalError::SampleOverflow)?;
    let stderr = values.and_then(|value| correlation_stderr(value, samples.len()));
    Ok(MetricResult {
        metric_id: metric.id.clone(),
        value: values,
        sample_count: count,
        stderr,
        valid: values.is_some(),
    })
}

fn pearson(samples: &[Sample]) -> Option<f64> {
    correlation(
        &samples
            .iter()
            .map(|sample| (sample.2, sample.3))
            .collect::<Vec<_>>(),
    )
}

fn rank_ic(samples: &[Sample]) -> Option<f64> {
    if samples.len() < 2 {
        return None;
    }
    let factor = average_ranks(&samples.iter().map(|sample| sample.2).collect::<Vec<_>>())?;
    let label = average_ranks(&samples.iter().map(|sample| sample.3).collect::<Vec<_>>())?;
    correlation(&factor.into_iter().zip(label).collect::<Vec<_>>())
}

fn average_ranks(values: &[f64]) -> Option<Vec<f64>> {
    let mut ordered = values.iter().copied().enumerate().collect::<Vec<_>>();
    ordered.sort_by(|left, right| left.1.total_cmp(&right.1).then(left.0.cmp(&right.0)));
    let mut ranks = vec![0.0; values.len()];
    let mut start = 0;
    while start < ordered.len() {
        let mut end = start + 1;
        while end < ordered.len() && ordered[end].1.to_bits() == ordered[start].1.to_bits() {
            end += 1;
        }
        let first = f64::from(u32::try_from(start).ok()?);
        let last = f64::from(u32::try_from(end - 1).ok()?);
        let average = f64::midpoint(first, last);
        for (index, _) in &ordered[start..end] {
            ranks[*index] = average;
        }
        start = end;
    }
    Some(ranks)
}

fn correlation(pairs: &[(f64, f64)]) -> Option<f64> {
    if pairs.len() < 2 {
        return None;
    }
    let count = f64::from(u32::try_from(pairs.len()).ok()?);
    let left_mean = pairs.iter().map(|pair| pair.0).sum::<f64>() / count;
    let right_mean = pairs.iter().map(|pair| pair.1).sum::<f64>() / count;
    let covariance = pairs
        .iter()
        .map(|pair| (pair.0 - left_mean) * (pair.1 - right_mean))
        .sum::<f64>();
    let left_variance = pairs
        .iter()
        .map(|pair| (pair.0 - left_mean).powi(2))
        .sum::<f64>();
    let right_variance = pairs
        .iter()
        .map(|pair| (pair.1 - right_mean).powi(2))
        .sum::<f64>();
    let denominator = (left_variance * right_variance).sqrt();
    (denominator > 0.0).then_some(covariance / denominator)
}

fn quantile_return(
    samples: &[Sample],
    args: &BTreeMap<String, Value>,
) -> Result<Option<f64>, EvalError> {
    let quantiles = args.get("quantiles").and_then(Value::as_u64).unwrap_or(5);
    let quantiles = usize::try_from(quantiles)
        .ok()
        .filter(|value| *value >= 2)
        .ok_or(EvalError::InvalidQuantiles)?;
    if samples.len() < quantiles {
        return Ok(None);
    }
    let mut ordered = samples.to_vec();
    ordered.sort_by(|left, right| left.2.total_cmp(&right.2).then(left.0.cmp(&right.0)));
    let bucket = ordered.len() / quantiles;
    let bucket_count = f64::from(u32::try_from(bucket).map_err(|_| EvalError::SampleOverflow)?);
    let bottom = ordered[..bucket].iter().map(|sample| sample.3).sum::<f64>() / bucket_count;
    let top = ordered[ordered.len() - bucket..]
        .iter()
        .map(|sample| sample.3)
        .sum::<f64>()
        / bucket_count;
    Ok(Some(top - bottom))
}

fn turnover(samples: &[Sample]) -> Option<f64> {
    let mut grouped = BTreeMap::<u64, Vec<(TimestampNs, f64)>>::new();
    for sample in samples {
        grouped
            .entry(sample.0)
            .or_default()
            .push((sample.1, sample.2));
    }
    let mut changes = Vec::new();
    for rows in grouped.values_mut() {
        rows.sort_by_key(|row| row.0);
        changes.extend(rows.windows(2).map(|pair| (pair[1].1 - pair[0].1).abs()));
    }
    let count = f64::from(u32::try_from(changes.len()).ok()?);
    Some(changes.iter().sum::<f64>() / count)
}

fn subperiod_stability(samples: &[Sample]) -> Option<f64> {
    if samples.len() < 4 {
        return None;
    }
    let middle = samples.len() / 2;
    let left = pearson(&samples[..middle])?;
    let right = pearson(&samples[middle..])?;
    Some(left.signum() * right.signum() * left.abs().min(right.abs()))
}

fn correlation_stderr(value: f64, count: usize) -> Option<f64> {
    if count <= 2 {
        return None;
    }
    let degrees_of_freedom = f64::from(u32::try_from(count - 2).ok()?);
    Some(((1.0 - value * value).max(0.0) / degrees_of_freedom).sqrt())
}

fn evaluate_gate(gate: &HardGate, metrics: &[MetricResult]) -> Result<GateResult, EvalError> {
    let actual = metrics
        .iter()
        .find(|metric| metric.metric_id == gate.metric)
        .and_then(|metric| metric.value);
    let expected = gate
        .value
        .as_f64()
        .ok_or_else(|| EvalError::InvalidGateValue(gate.metric.clone()))?;
    let passed = actual.is_some_and(|actual| match gate.op {
        GateOperator::GreaterEqual => actual >= expected,
        GateOperator::LessEqual => actual <= expected,
        GateOperator::Greater => actual > expected,
        GateOperator::Less => actual < expected,
        GateOperator::Equal => actual.to_bits() == expected.to_bits(),
    });
    Ok(GateResult {
        metric: gate.metric.clone(),
        passed,
    })
}

fn excluded_mask(flags: &[String]) -> Result<u32, EvalError> {
    flags.iter().try_fold(0_u32, |mask, flag| {
        let bit = match flag.as_str() {
            "OUTSIDE_SESSION" => 1 << 0,
            "INVALID_PRICE" => 1 << 1,
            "SEQUENCE_GAP" => 1 << 2,
            "STALE_QUOTE" => 1 << 3,
            _ => return Err(EvalError::UnknownQualityFlag(flag.clone())),
        };
        Ok(mask | bit)
    })
}

fn utc_date(timestamp: TimestampNs) -> Result<DateValue, EvalError> {
    let days = timestamp.unix_nanos().div_euclid(86_400_000_000_000);
    DateValue::from_date32(i32::try_from(days).map_err(|_| EvalError::DateOverflow)?)
}

fn evidence_hash(evidence: &EvidenceBundle) -> Result<ContentHash, EvalError> {
    let mut value = serde_json::to_value(evidence)?;
    value
        .as_object_mut()
        .ok_or(EvalError::SerializationInvariant)?
        .remove("evidence_hash");
    hash_canonical_json(&value).map_err(EvalError::Canonical)
}

fn seal_evidence(evidence: &EvidenceBundle) -> Result<EvidenceBundle, EvalError> {
    // Evidence is a persisted JSON fact, so executor floating-point facts are first projected to
    // a stable 13-significant-digit decimal lattice. This prevents a platform/parser boundary
    // case from selecting an adjacent IEEE-754 value on a later SQLite JSON round-trip.
    let mut stable = evidence.clone();
    stable.coverage = stable_evidence_float(stable.coverage);
    for metric in &mut stable.metrics {
        metric.value = metric.value.map(stable_evidence_float);
        metric.stderr = metric.stderr.map(stable_evidence_float);
    }
    let bytes = serde_json::to_vec(&stable)?;
    let mut normalized = serde_json::from_slice::<EvidenceBundle>(&bytes)?;
    normalized.evidence_hash = evidence_hash(&normalized)?;
    Ok(normalized)
}

fn stable_evidence_float(value: f64) -> f64 {
    format!("{value:.12e}").parse::<f64>().unwrap_or(value)
}

/// Split/evaluation contract or computation failure.
#[derive(Debug, Error)]
pub enum EvalError {
    #[error("canonical evaluation hashing failed: {0}")]
    Canonical(#[from] CanonicalJsonError),
    #[error("evaluation JSON failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid ISO date '{0}'")]
    InvalidDate(String),
    #[error("date arithmetic overflow")]
    DateOverflow,
    #[error("invalid trading-day duration '{0}'")]
    InvalidTradingDays(String),
    #[error("unsupported SplitPlan version '{0}'")]
    UnsupportedSplitVersion(String),
    #[error("unsupported EvaluationPlan version '{0}'")]
    UnsupportedEvaluationVersion(String),
    #[error("split segment {0:?} is empty")]
    EmptySegment(EvaluationView),
    #[error("split date range must have start < end")]
    InvalidDateRange,
    #[error("split segments {0:?} and {1:?} overlap")]
    OverlappingSegments(EvaluationView, EvaluationView),
    #[error("minimum coverage must be finite within [0,1]")]
    InvalidCoverageThreshold,
    #[error("unknown metric '{0}'")]
    UnknownMetric(String),
    #[error("duplicate metric '{0}'")]
    DuplicateMetric(String),
    #[error("unknown quality flag '{0}'")]
    UnknownQualityFlag(String),
    #[error("duplicate label key")]
    DuplicateLabel,
    #[error("label horizon ends before observation")]
    LabelTimeReversal,
    #[error("sample count overflow")]
    SampleOverflow,
    #[error("quantiles must be at least two")]
    InvalidQuantiles,
    #[error("hard gate for '{0}' requires a numeric value")]
    InvalidGateValue(String),
    #[error("evidence serialization did not produce an object")]
    SerializationInvariant,
    #[error("supplemental executor Evidence facts are inconsistent or non-finite")]
    InvalidEvidenceFacts,
    #[error("evidence hash mismatch: expected {expected}, got {actual}")]
    EvidenceHashMismatch {
        expected: ContentHash,
        actual: ContentHash,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn date(value: &str) -> DateValue {
        DateValue::parse(value).unwrap()
    }

    fn segment(start: &str, end: &str, visibility: MetricVisibility) -> SplitSegment {
        SplitSegment {
            ranges: vec![DateRange {
                start: date(start),
                end: date(end),
            }],
            visibility,
            max_family_accesses: None,
            max_total_accesses: None,
        }
    }

    fn split() -> SplitPlan {
        SplitPlan {
            schema_version: "1.0".to_owned(),
            name: "golden".to_owned(),
            calendar_ref: ResourceRef::parse("calendar:test@v1").unwrap(),
            segments: SplitSegments {
                exploration: segment("2020-01-01", "2021-01-01", MetricVisibility::FullMetrics),
                selection: segment("2021-01-01", "2022-01-01", MetricVisibility::PolicyFiltered),
                locked_test: segment("2022-01-01", "2023-01-01", MetricVisibility::ReleaseSummary),
            },
            walk_forward: WalkForward {
                enabled: true,
                train_duration: TradingDays::parse("100trading_days").unwrap(),
                validation_duration: TradingDays::parse("20trading_days").unwrap(),
                step: TradingDays::parse("20trading_days").unwrap(),
            },
            purge: TradingDays::parse("5trading_days").unwrap(),
            embargo: TradingDays::parse("5trading_days").unwrap(),
        }
    }

    #[test]
    fn purge_and_embargo_exclude_boundary_samples() {
        let split = split();
        assert_eq!(
            split
                .classify(
                    EvaluationView::Exploration,
                    date("2020-01-03"),
                    date("2020-01-04")
                )
                .unwrap(),
            SampleSplitStatus::Embargoed
        );
        assert_eq!(
            split
                .classify(
                    EvaluationView::Exploration,
                    date("2020-12-29"),
                    date("2021-01-02")
                )
                .unwrap(),
            SampleSplitStatus::Purged
        );
        assert_eq!(
            split
                .classify(
                    EvaluationView::Exploration,
                    date("2020-06-01"),
                    date("2020-06-02")
                )
                .unwrap(),
            SampleSplitStatus::Included
        );
    }

    #[test]
    fn evaluator_aligns_factor_and_label_only_at_controlled_boundary() {
        const JUNE_1_2020_UTC_NS: i64 = 1_590_969_600_000_000_000;

        let plan = EvaluationPlan {
            schema_version: "1.0".to_owned(),
            name: "golden".to_owned(),
            label_spec_ref: ResourceRef::parse("label:forward@v1").unwrap(),
            sample_policy: SamplePolicy {
                exclude_quality_flags: vec![],
                minimum_coverage: 1.0,
                minimum_samples: 3,
            },
            metrics: vec![
                MetricSpec {
                    id: "ic@1".to_owned(),
                    group_by: vec![],
                    args: BTreeMap::new(),
                },
                MetricSpec {
                    id: "rank_ic@1".to_owned(),
                    group_by: vec![],
                    args: BTreeMap::new(),
                },
            ],
            robustness: None,
            hard_gates: vec![HardGate {
                metric: "ic@1".to_owned(),
                op: GateOperator::GreaterEqual,
                value: Value::from(0.9),
            }],
        };
        let observation_date = date("2020-06-01");
        let mut factors = Vec::new();
        let mut labels = Vec::new();
        for instrument in 1_u32..=3 {
            let observation =
                TimestampNs::from_unix_nanos(JUNE_1_2020_UTC_NS + i64::from(instrument));
            factors.push(FactorObservation {
                instrument_id: u64::from(instrument),
                observation_time: observation,
                available_at: observation,
                trading_date: observation_date,
                value: Some(f64::from(instrument)),
                is_valid: true,
                quality_flags: 0,
            });
            labels.push(LabelValue {
                instrument_id: u64::from(instrument),
                observation_time: observation,
                horizon_end: TimestampNs::from_unix_nanos(
                    JUNE_1_2020_UTC_NS + i64::from(instrument) + 1,
                ),
                value_f64: Some(f64::from(instrument) * 2.0),
                price_basis: "close".to_owned(),
                is_censored: false,
                is_valid: true,
                quality_flags: 0,
            });
        }
        let evidence = Evaluator
            .evaluate(
                &plan,
                &split(),
                EvaluationView::Exploration,
                &factors,
                &labels,
            )
            .unwrap();
        assert_eq!(evidence.valid_samples, 3);
        assert!((evidence.metrics[1].value.unwrap() - 1.0).abs() < 1e-12);
        assert!(evidence.hard_gates[0].passed);
    }
}
