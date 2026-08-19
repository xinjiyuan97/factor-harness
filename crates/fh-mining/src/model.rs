use std::collections::{BTreeMap, BTreeSet};

use fh_types::{ContentHash, TimestampNs, hash_canonical_json};
use serde::{Deserialize, Serialize};

use crate::{MiningError, novelty::solve};

/// A split view legally usable for fitting. `locked_test` is intentionally unrepresentable.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrainingView {
    Exploration,
    Selection,
}

/// Missing-value behaviour fitted and applied by Rust.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MissingPolicy {
    Mean,
    Reject,
}

/// Training-only preprocessing request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreprocessPlan {
    pub zscore: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clip_stddevs: Option<f64>,
    pub missing: MissingPolicy,
}

/// Supported deterministic combination models.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CombinationMethod {
    EqualWeight,
    IcWeight,
    Ridge { lambda: f64 },
}

/// One aligned row. Feature keys make component order semantically irrelevant.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeatureRow {
    pub observation_time: TimestampNs,
    pub features: BTreeMap<ContentHash, Option<f64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<f64>,
}

/// Authorized model dataset backed by an immutable factor artifact and governed split.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelDataset {
    pub source_artifact_hash: ContentHash,
    pub split_plan_hash: ContentHash,
    pub view: TrainingView,
    pub rows: Vec<FeatureRow>,
}

/// One model fitting request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelFitRequest {
    pub schema_version: String,
    pub method: CombinationMethod,
    pub preprocessing: PreprocessPlan,
    pub dataset: ModelDataset,
}

/// Parameters fitted exclusively from the supplied training rows.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FittedPreprocessor {
    pub components: Vec<ContentHash>,
    pub means: Vec<f64>,
    pub scales: Vec<f64>,
    pub zscore: bool,
    pub clip_stddevs: Option<f64>,
    pub missing: MissingPolicy,
}

/// Immutable, self-hashing combination model with full data/split lineage.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelArtifact {
    pub schema_version: String,
    pub method: CombinationMethod,
    pub components: Vec<ContentHash>,
    pub coefficients: Vec<f64>,
    pub intercept: f64,
    pub preprocessing: FittedPreprocessor,
    pub source_artifact_hash: ContentHash,
    pub split_plan_hash: ContentHash,
    pub training_view: TrainingView,
    pub training_data_hash: ContentHash,
    pub training_row_count: u64,
    pub model_hash: ContentHash,
}

impl ModelArtifact {
    /// Recomputes the model identity and rejects mutated model facts.
    ///
    /// # Errors
    ///
    /// Returns an error if canonical hashing fails or the embedded hash is stale.
    pub fn verify_hash(&self) -> Result<(), MiningError> {
        let actual = model_hash(self)?;
        if actual != self.model_hash {
            return Err(MiningError::ModelHashMismatch {
                expected: self.model_hash,
                actual,
            });
        }
        Ok(())
    }
}

/// Out-of-sample prediction tied to its observation time.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelPrediction {
    pub observation_time: TimestampNs,
    pub value: f64,
}

/// One explicit train → validation fold. All ranges are half-open.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WalkForwardFold {
    pub fold_id: String,
    pub train_start: TimestampNs,
    pub train_end: TimestampNs,
    pub validation_start: TimestampNs,
    pub validation_end: TimestampNs,
}

/// Fitted models and validation-only predictions for every fold.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WalkForwardResult {
    pub models: BTreeMap<String, ModelArtifact>,
    pub predictions: BTreeMap<String, Vec<ModelPrediction>>,
}

/// Deterministic multi-factor model fitter.
#[derive(Clone, Copy, Debug, Default)]
pub struct ModelFitter;

impl ModelFitter {
    /// Fits a self-hashing model using only the rows explicitly supplied in `request.dataset`.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid preprocessing, empty data, missing features, or singular fits.
    pub fn fit(&self, request: &ModelFitRequest) -> Result<ModelArtifact, MiningError> {
        if request.schema_version != "1.0" {
            return Err(MiningError::UnsupportedVersion(
                request.schema_version.clone(),
            ));
        }
        validate_preprocessing(&request.preprocessing)?;
        if let CombinationMethod::Ridge { lambda } = request.method
            && (!lambda.is_finite() || lambda < 0.0)
        {
            return Err(MiningError::InvalidRidgeLambda);
        }
        let training_rows = request
            .dataset
            .rows
            .iter()
            .filter(|row| row.label.is_some_and(f64::is_finite))
            .collect::<Vec<_>>();
        if training_rows.is_empty() {
            return Err(MiningError::EmptyTrainingSet);
        }
        let components = training_rows
            .iter()
            .flat_map(|row| row.features.keys().copied())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        if components.is_empty() {
            return Err(MiningError::EmptyFeatureSet);
        }
        let preprocessor = fit_preprocessor(&components, &training_rows, &request.preprocessing)?;
        let matrix = training_rows
            .iter()
            .map(|row| transform(&preprocessor, row))
            .collect::<Result<Vec<_>, _>>()?;
        let labels = training_rows
            .iter()
            .map(|row| row.label.unwrap_or_default())
            .collect::<Vec<_>>();
        let (intercept, coefficients) = fit_coefficients(&request.method, &matrix, &labels)?;
        let training_data_hash = hash_canonical_json(&serde_json::json!({
            "source_artifact_hash": request.dataset.source_artifact_hash,
            "split_plan_hash": request.dataset.split_plan_hash,
            "view": request.dataset.view,
            "rows": training_rows,
        }))?;
        let mut artifact = ModelArtifact {
            schema_version: "1.0".to_owned(),
            method: request.method.clone(),
            components: components.clone(),
            coefficients,
            intercept,
            preprocessing: preprocessor,
            source_artifact_hash: request.dataset.source_artifact_hash,
            split_plan_hash: request.dataset.split_plan_hash,
            training_view: request.dataset.view,
            training_data_hash,
            training_row_count: u64::try_from(training_rows.len()).unwrap_or(u64::MAX),
            model_hash: ContentHash::digest(b"staged-model-artifact"),
        };
        artifact.model_hash = model_hash(&artifact)?;
        Ok(artifact)
    }

    /// Applies a verified model without fitting or changing preprocessing parameters.
    ///
    /// # Errors
    ///
    /// Returns an error for artifact tampering or rejected missing values.
    pub fn predict(
        &self,
        artifact: &ModelArtifact,
        rows: &[FeatureRow],
    ) -> Result<Vec<ModelPrediction>, MiningError> {
        artifact.verify_hash()?;
        rows.iter()
            .map(|row| {
                let features = transform(&artifact.preprocessing, row)?;
                let value = artifact.intercept
                    + artifact
                        .coefficients
                        .iter()
                        .zip(features)
                        .map(|(coefficient, feature)| coefficient * feature)
                        .sum::<f64>();
                Ok(ModelPrediction {
                    observation_time: row.observation_time,
                    value,
                })
            })
            .collect()
    }

    /// Fits each fold on its train range and predicts only its later validation range.
    ///
    /// # Errors
    ///
    /// Returns an error if a fold overlaps/reverses time or any fold fit fails.
    pub fn fit_walk_forward(
        &self,
        request: &ModelFitRequest,
        folds: &[WalkForwardFold],
    ) -> Result<WalkForwardResult, MiningError> {
        let mut models = BTreeMap::new();
        let mut predictions = BTreeMap::new();
        for fold in folds {
            if fold.fold_id.is_empty()
                || fold.train_start >= fold.train_end
                || fold.train_end > fold.validation_start
                || fold.validation_start >= fold.validation_end
                || models.contains_key(&fold.fold_id)
            {
                return Err(MiningError::InvalidFold(fold.fold_id.clone()));
            }
            let mut fold_request = request.clone();
            fold_request.dataset.rows = request
                .dataset
                .rows
                .iter()
                .filter(|row| {
                    row.observation_time >= fold.train_start
                        && row.observation_time < fold.train_end
                })
                .cloned()
                .collect();
            let validation = request
                .dataset
                .rows
                .iter()
                .filter(|row| {
                    row.observation_time >= fold.validation_start
                        && row.observation_time < fold.validation_end
                })
                .cloned()
                .collect::<Vec<_>>();
            let artifact = self.fit(&fold_request)?;
            let fold_predictions = self.predict(&artifact, &validation)?;
            models.insert(fold.fold_id.clone(), artifact);
            predictions.insert(fold.fold_id.clone(), fold_predictions);
        }
        Ok(WalkForwardResult {
            models,
            predictions,
        })
    }
}

fn validate_preprocessing(plan: &PreprocessPlan) -> Result<(), MiningError> {
    if plan
        .clip_stddevs
        .is_some_and(|value| !value.is_finite() || value <= 0.0)
        || (plan.clip_stddevs.is_some() && !plan.zscore)
    {
        return Err(MiningError::InvalidClip);
    }
    Ok(())
}

fn fit_preprocessor(
    components: &[ContentHash],
    rows: &[&FeatureRow],
    plan: &PreprocessPlan,
) -> Result<FittedPreprocessor, MiningError> {
    let mut means = Vec::with_capacity(components.len());
    let mut scales = Vec::with_capacity(components.len());
    for component in components {
        let values = rows
            .iter()
            .filter_map(|row| row.features.get(component).copied().flatten())
            .filter(|value| value.is_finite())
            .collect::<Vec<_>>();
        if values.is_empty() {
            return Err(MiningError::EmptyFeatureValues(*component));
        }
        let count = u32::try_from(values.len()).unwrap_or(u32::MAX);
        let mean = values.iter().sum::<f64>() / f64::from(count);
        let variance = values
            .iter()
            .map(|value| (value - mean).powi(2))
            .sum::<f64>()
            / f64::from(count);
        means.push(mean);
        scales.push(if plan.zscore && variance > 0.0 {
            variance.sqrt()
        } else {
            1.0
        });
    }
    Ok(FittedPreprocessor {
        components: components.to_vec(),
        means,
        scales,
        zscore: plan.zscore,
        clip_stddevs: plan.clip_stddevs,
        missing: plan.missing,
    })
}

fn transform(preprocessor: &FittedPreprocessor, row: &FeatureRow) -> Result<Vec<f64>, MiningError> {
    preprocessor
        .components
        .iter()
        .enumerate()
        .map(|(index, component)| {
            let raw = row.features.get(component).copied().flatten();
            let value = match raw.filter(|value| value.is_finite()) {
                Some(value) => value,
                None if preprocessor.missing == MissingPolicy::Mean => preprocessor.means[index],
                None => return Err(MiningError::MissingFeature(*component)),
            };
            let transformed = if preprocessor.zscore {
                (value - preprocessor.means[index]) / preprocessor.scales[index]
            } else {
                value
            };
            Ok(preprocessor
                .clip_stddevs
                .map_or(transformed, |limit| transformed.clamp(-limit, limit)))
        })
        .collect()
}

fn fit_coefficients(
    method: &CombinationMethod,
    matrix: &[Vec<f64>],
    labels: &[f64],
) -> Result<(f64, Vec<f64>), MiningError> {
    let columns = matrix[0].len();
    let count = u32::try_from(labels.len()).unwrap_or(u32::MAX);
    let label_mean = labels.iter().sum::<f64>() / f64::from(count);
    match method {
        CombinationMethod::EqualWeight => {
            let column_count = u32::try_from(columns).unwrap_or(u32::MAX);
            Ok((0.0, vec![1.0 / f64::from(column_count); columns]))
        }
        CombinationMethod::IcWeight => {
            let mut coefficients = (0..columns)
                .map(|column| correlation_column(matrix, labels, column))
                .collect::<Vec<_>>();
            let normalizer = coefficients.iter().map(|value| value.abs()).sum::<f64>();
            if normalizer > 0.0 {
                for coefficient in &mut coefficients {
                    *coefficient /= normalizer;
                }
            } else {
                let column_count = u32::try_from(columns).unwrap_or(u32::MAX);
                coefficients.fill(1.0 / f64::from(column_count));
            }
            Ok((0.0, coefficients))
        }
        CombinationMethod::Ridge { lambda } => {
            let mut gram = vec![vec![0.0; columns]; columns];
            let mut rhs = vec![0.0; columns];
            let feature_means = (0..columns)
                .map(|column| matrix.iter().map(|row| row[column]).sum::<f64>() / f64::from(count))
                .collect::<Vec<_>>();
            for (row, label) in matrix.iter().zip(labels) {
                for left in 0..columns {
                    let centered_left = row[left] - feature_means[left];
                    rhs[left] += centered_left * (*label - label_mean);
                    for right in 0..columns {
                        gram[left][right] += centered_left * (row[right] - feature_means[right]);
                    }
                }
            }
            for (index, row) in gram.iter_mut().enumerate() {
                row[index] += *lambda;
            }
            let coefficients = solve(gram, rhs)?;
            let intercept = label_mean
                - coefficients
                    .iter()
                    .zip(feature_means)
                    .map(|(coefficient, mean)| coefficient * mean)
                    .sum::<f64>();
            Ok((intercept, coefficients))
        }
    }
}

fn correlation_column(matrix: &[Vec<f64>], labels: &[f64], column: usize) -> f64 {
    let count = u32::try_from(labels.len()).unwrap_or(u32::MAX);
    let feature_mean = matrix.iter().map(|row| row[column]).sum::<f64>() / f64::from(count);
    let label_mean = labels.iter().sum::<f64>() / f64::from(count);
    let mut covariance = 0.0;
    let mut feature_variance = 0.0;
    let mut label_variance = 0.0;
    for (row, label) in matrix.iter().zip(labels) {
        let feature_delta = row[column] - feature_mean;
        let label_delta = *label - label_mean;
        covariance += feature_delta * label_delta;
        feature_variance += feature_delta * feature_delta;
        label_variance += label_delta * label_delta;
    }
    let denominator = (feature_variance * label_variance).sqrt();
    if denominator > 0.0 {
        (covariance / denominator).clamp(-1.0, 1.0)
    } else {
        0.0
    }
}

fn model_hash(artifact: &ModelArtifact) -> Result<ContentHash, MiningError> {
    let mut staged = artifact.clone();
    staged.model_hash = ContentHash::digest(b"staged-model-artifact");
    Ok(hash_canonical_json(&staged)?)
}
