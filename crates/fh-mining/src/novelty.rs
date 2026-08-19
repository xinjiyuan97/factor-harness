use std::collections::{BTreeMap, BTreeSet};

use fh_types::ContentHash;
use serde::{Deserialize, Serialize};

use crate::MiningError;

/// One aligned factor value series. Row identity/alignment is owned by the caller's artifact.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactorSeries {
    pub factor_id: ContentHash,
    pub values: Vec<Option<f64>>,
}

/// An undirected redundancy edge retained above the configured absolute-correlation threshold.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CorrelationEdge {
    pub left: ContentHash,
    pub right: ContentHash,
    pub correlation: f64,
    pub overlapping_rows: u64,
}

/// Per-factor novelty relative to the supplied comparison library.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NoveltyScore {
    pub factor_id: ContentHash,
    pub novelty: f64,
    pub maximum_absolute_correlation: f64,
    pub closest_factor: Option<ContentHash>,
}

/// Deterministic correlation graph, connected-component clusters, and novelty facts.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NoveltyReport {
    pub row_count: u64,
    pub threshold: f64,
    pub edges: Vec<CorrelationEdge>,
    pub clusters: Vec<Vec<ContentHash>>,
    pub scores: Vec<NoveltyScore>,
}

/// Residual factor values and fitted training-only regression parameters.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ResidualizedSeries {
    pub target: ContentHash,
    pub controls: Vec<ContentHash>,
    pub intercept: f64,
    pub coefficients: Vec<f64>,
    pub values: Vec<Option<f64>>,
    pub complete_rows: u64,
    pub in_sample_r_squared: f64,
}

/// Multi-factor redundancy and residual-information analysis.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoveltyAnalyzer;

impl NoveltyAnalyzer {
    /// Builds a pairwise correlation graph and deterministic connected-component clustering.
    ///
    /// # Errors
    ///
    /// Returns an error for empty, duplicated, misaligned, or non-finite inputs.
    pub fn analyze(
        &self,
        series: &[FactorSeries],
        threshold: f64,
    ) -> Result<NoveltyReport, MiningError> {
        if series.is_empty() {
            return Err(MiningError::EmptyFactorUniverse);
        }
        if !threshold.is_finite() || !(0.0..=1.0).contains(&threshold) {
            return Err(MiningError::InvalidCorrelationThreshold);
        }
        let row_count = validate_series(series)?;
        let mut ordered = series.iter().collect::<Vec<_>>();
        ordered.sort_by_key(|factor| factor.factor_id);
        let mut edges = Vec::new();
        let mut nearest = BTreeMap::<ContentHash, (f64, ContentHash)>::new();
        let mut adjacency = ordered
            .iter()
            .map(|factor| (factor.factor_id, BTreeSet::new()))
            .collect::<BTreeMap<_, _>>();
        for left_index in 0..ordered.len() {
            for right_index in (left_index + 1)..ordered.len() {
                let left = ordered[left_index];
                let right = ordered[right_index];
                let (correlation, overlap) = pearson(&left.values, &right.values);
                let Some(correlation) = correlation else {
                    continue;
                };
                let absolute = correlation.abs();
                update_nearest(&mut nearest, left.factor_id, right.factor_id, absolute);
                update_nearest(&mut nearest, right.factor_id, left.factor_id, absolute);
                if absolute >= threshold {
                    if let Some(peers) = adjacency.get_mut(&left.factor_id) {
                        peers.insert(right.factor_id);
                    }
                    if let Some(peers) = adjacency.get_mut(&right.factor_id) {
                        peers.insert(left.factor_id);
                    }
                    edges.push(CorrelationEdge {
                        left: left.factor_id,
                        right: right.factor_id,
                        correlation,
                        overlapping_rows: u64::try_from(overlap).unwrap_or(u64::MAX),
                    });
                }
            }
        }
        let clusters = connected_components(&adjacency);
        let scores = ordered
            .iter()
            .map(|factor| {
                let closest = nearest.get(&factor.factor_id).copied();
                let maximum = closest.map_or(0.0, |value| value.0);
                NoveltyScore {
                    factor_id: factor.factor_id,
                    novelty: 1.0 - maximum,
                    maximum_absolute_correlation: maximum,
                    closest_factor: closest.map(|value| value.1),
                }
            })
            .collect();
        Ok(NoveltyReport {
            row_count: u64::try_from(row_count).unwrap_or(u64::MAX),
            threshold,
            edges,
            clusters,
            scores,
        })
    }

    /// Fits a ridge residualization on complete rows and applies it to the same aligned panel.
    ///
    /// The caller controls the authorized training slice; no split is inferred or widened here.
    ///
    /// # Errors
    ///
    /// Returns an error for unknown factors, insufficient complete rows, or singular systems.
    pub fn residualize(
        &self,
        series: &[FactorSeries],
        target: ContentHash,
        controls: &[ContentHash],
        ridge_lambda: f64,
    ) -> Result<ResidualizedSeries, MiningError> {
        if !ridge_lambda.is_finite() || ridge_lambda < 0.0 {
            return Err(MiningError::InvalidRidgeLambda);
        }
        validate_series(series)?;
        let index = series
            .iter()
            .map(|factor| (factor.factor_id, factor))
            .collect::<BTreeMap<_, _>>();
        let target_series = index
            .get(&target)
            .ok_or(MiningError::MissingTarget(target))?;
        let mut controls = controls.to_vec();
        controls.sort();
        controls.dedup();
        controls.retain(|factor| *factor != target);
        let control_series = controls
            .iter()
            .map(|factor| {
                index
                    .get(factor)
                    .copied()
                    .ok_or(MiningError::MissingTarget(*factor))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let complete = (0..target_series.values.len())
            .filter_map(|row| {
                let target_value = finite(target_series.values[row])?;
                let features = control_series
                    .iter()
                    .map(|factor| finite(factor.values[row]))
                    .collect::<Option<Vec<_>>>()?;
                Some((row, target_value, features))
            })
            .collect::<Vec<_>>();
        if complete.len() <= controls.len() {
            return Err(MiningError::InsufficientResidualRows);
        }
        let target_mean = mean(complete.iter().map(|(_, value, _)| *value));
        let feature_means = (0..controls.len())
            .map(|column| mean(complete.iter().map(|(_, _, values)| values[column])))
            .collect::<Vec<_>>();
        let mut gram = vec![vec![0.0; controls.len()]; controls.len()];
        let mut rhs = vec![0.0; controls.len()];
        for (_, target_value, features) in &complete {
            let centered_target = *target_value - target_mean;
            for left in 0..controls.len() {
                let centered_left = features[left] - feature_means[left];
                rhs[left] += centered_left * centered_target;
                for right in 0..controls.len() {
                    gram[left][right] += centered_left * (features[right] - feature_means[right]);
                }
            }
        }
        for (index, row) in gram.iter_mut().enumerate() {
            row[index] += ridge_lambda;
        }
        let coefficients = if controls.is_empty() {
            Vec::new()
        } else {
            solve(gram, rhs)?
        };
        let intercept = target_mean
            - coefficients
                .iter()
                .zip(&feature_means)
                .map(|(coefficient, value)| coefficient * value)
                .sum::<f64>();
        let mut residuals = vec![None; target_series.values.len()];
        let mut squared_error = 0.0;
        let mut total_squares = 0.0;
        for (row, target_value, features) in &complete {
            let prediction = intercept
                + coefficients
                    .iter()
                    .zip(features)
                    .map(|(coefficient, value)| coefficient * value)
                    .sum::<f64>();
            let residual = *target_value - prediction;
            residuals[*row] = Some(residual);
            squared_error += residual * residual;
            total_squares += (*target_value - target_mean).powi(2);
        }
        let in_sample_r_squared = if total_squares > 0.0 {
            1.0 - squared_error / total_squares
        } else {
            0.0
        };
        Ok(ResidualizedSeries {
            target,
            controls,
            intercept,
            coefficients,
            values: residuals,
            complete_rows: u64::try_from(complete.len()).unwrap_or(u64::MAX),
            in_sample_r_squared,
        })
    }
}

fn validate_series(series: &[FactorSeries]) -> Result<usize, MiningError> {
    let Some(first) = series.first() else {
        return Err(MiningError::EmptyFactorUniverse);
    };
    let rows = first.values.len();
    let mut ids = BTreeSet::new();
    for factor in series {
        if !ids.insert(factor.factor_id) {
            return Err(MiningError::DuplicateFactor(factor.factor_id));
        }
        if factor.values.len() != rows {
            return Err(MiningError::RowCountMismatch(factor.factor_id));
        }
    }
    Ok(rows)
}

fn finite(value: Option<f64>) -> Option<f64> {
    value.filter(|value| value.is_finite())
}

fn pearson(left: &[Option<f64>], right: &[Option<f64>]) -> (Option<f64>, usize) {
    let pairs = left
        .iter()
        .zip(right)
        .filter_map(|(left, right)| Some((finite(*left)?, finite(*right)?)))
        .collect::<Vec<_>>();
    if pairs.len() < 2 {
        return (None, pairs.len());
    }
    let left_mean = mean(pairs.iter().map(|value| value.0));
    let right_mean = mean(pairs.iter().map(|value| value.1));
    let mut covariance = 0.0;
    let mut left_variance = 0.0;
    let mut right_variance = 0.0;
    for (left, right) in &pairs {
        let left_delta = left - left_mean;
        let right_delta = right - right_mean;
        covariance += left_delta * right_delta;
        left_variance += left_delta * left_delta;
        right_variance += right_delta * right_delta;
    }
    let denominator = (left_variance * right_variance).sqrt();
    (
        (denominator > 0.0).then_some((covariance / denominator).clamp(-1.0, 1.0)),
        pairs.len(),
    )
}

fn mean(values: impl Iterator<Item = f64>) -> f64 {
    let (sum, count) = values.fold((0.0, 0_u32), |(sum, count), value| {
        (sum + value, count.saturating_add(1))
    });
    sum / f64::from(count)
}

fn update_nearest(
    nearest: &mut BTreeMap<ContentHash, (f64, ContentHash)>,
    factor: ContentHash,
    peer: ContentHash,
    correlation: f64,
) {
    let current = nearest.entry(factor).or_insert((correlation, peer));
    if correlation.total_cmp(&current.0).is_gt()
        || (correlation.total_cmp(&current.0).is_eq() && peer < current.1)
    {
        *current = (correlation, peer);
    }
}

fn connected_components(
    adjacency: &BTreeMap<ContentHash, BTreeSet<ContentHash>>,
) -> Vec<Vec<ContentHash>> {
    let mut visited = BTreeSet::new();
    let mut components = Vec::new();
    for start in adjacency.keys().copied() {
        if !visited.insert(start) {
            continue;
        }
        let mut stack = vec![start];
        let mut component = Vec::new();
        while let Some(node) = stack.pop() {
            component.push(node);
            for peer in adjacency.get(&node).into_iter().flatten().rev() {
                if visited.insert(*peer) {
                    stack.push(*peer);
                }
            }
        }
        component.sort();
        components.push(component);
    }
    components.sort_by_key(|component| component[0]);
    components
}

pub(crate) fn solve(mut matrix: Vec<Vec<f64>>, mut rhs: Vec<f64>) -> Result<Vec<f64>, MiningError> {
    let size = rhs.len();
    for pivot in 0..size {
        let best = (pivot..size)
            .max_by(|left, right| {
                matrix[*left][pivot]
                    .abs()
                    .total_cmp(&matrix[*right][pivot].abs())
            })
            .expect("pivot range is non-empty");
        if matrix[best][pivot].abs() <= f64::EPSILON {
            return Err(MiningError::SingularSystem);
        }
        matrix.swap(pivot, best);
        rhs.swap(pivot, best);
        let divisor = matrix[pivot][pivot];
        for value in &mut matrix[pivot][pivot..] {
            *value /= divisor;
        }
        rhs[pivot] /= divisor;
        let pivot_row = matrix[pivot].clone();
        for row in 0..size {
            if row == pivot {
                continue;
            }
            let multiplier = matrix[row][pivot];
            for (value, pivot_value) in matrix[row][pivot..].iter_mut().zip(&pivot_row[pivot..]) {
                *value -= multiplier * pivot_value;
            }
            rhs[row] -= multiplier * rhs[pivot];
        }
    }
    Ok(rhs)
}
