use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, BufReader, Read},
    path::{Component, Path},
};

use fh_types::{CanonicalJsonError, ContentHash, ObjectId, TimestampNs, hash_canonical_json};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::{
    DataSchemaError, QualityCode, QualityReport, QualitySeverity, QualityViolation,
    descriptor_for_ref, fingerprint_arrow_schema,
};

/// Data snapshot lifecycle state.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotState {
    Draft,
    Validating,
    Sealed,
    Invalid,
    Archived,
}

impl SnapshotState {
    /// Returns whether the lifecycle permits a transition to `next`.
    #[must_use]
    pub const fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Draft, Self::Validating)
                | (Self::Validating, Self::Draft | Self::Sealed | Self::Invalid)
                | (Self::Sealed, Self::Invalid | Self::Archived)
                | (Self::Invalid, Self::Archived)
        )
    }
}

/// One immutable Parquet partition referenced by a snapshot.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DatasetPartition {
    pub uri: String,
    pub content_hash: ContentHash,
    pub size_bytes: u64,
    pub row_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_event_time: Option<TimestampNs>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_event_time: Option<TimestampNs>,
    pub partition_values: BTreeMap<String, Value>,
}

/// Immutable manifest defining the exact input bytes for an experiment.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DataSnapshotManifest {
    pub schema_version: String,
    pub snapshot_id: ObjectId,
    pub dataset_ref: String,
    pub dataset_schema_fingerprint: ContentHash,
    pub state: SnapshotState,
    pub created_at: TimestampNs,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sealed_at: Option<TimestampNs>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub calendar_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instrument_master_snapshot_id: Option<ObjectId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supersedes: Option<ObjectId>,
    pub ordering: Vec<String>,
    pub partitions: Vec<DatasetPartition>,
    pub quality_report_ref: ContentHash,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub manifest_hash: Option<ContentHash>,
}

impl DataSnapshotManifest {
    /// Computes the semantic manifest hash while excluding the self-referential field.
    ///
    /// # Errors
    ///
    /// Returns an error when the manifest cannot be serialized canonically.
    pub fn computed_hash(&self) -> Result<ContentHash, SnapshotError> {
        let mut unhashed = self.clone();
        unhashed.manifest_hash = None;
        hash_canonical_json(&unhashed).map_err(SnapshotError::Canonical)
    }

    /// Sets the manifest hash after all other fields have been finalized.
    ///
    /// # Errors
    ///
    /// Returns an error when canonical hashing fails.
    pub fn seal_hash(&mut self) -> Result<ContentHash, SnapshotError> {
        let hash = self.computed_hash()?;
        self.manifest_hash = Some(hash);
        Ok(hash)
    }

    /// Verifies that the stored hash matches the semantic manifest.
    ///
    /// # Errors
    ///
    /// Returns an error when the hash is absent, canonicalization fails, or it differs.
    pub fn verify_hash(&self) -> Result<(), SnapshotError> {
        let stored = self
            .manifest_hash
            .ok_or(SnapshotError::MissingManifestHash)?;
        let computed = self.computed_hash()?;
        if stored != computed {
            return Err(SnapshotError::ManifestHashMismatch { stored, computed });
        }
        Ok(())
    }
}

/// Loads a typed manifest from JSON.
///
/// # Errors
///
/// Returns an error for file I/O or invalid JSON/contracts.
pub fn load_manifest(path: &Path) -> Result<DataSnapshotManifest, SnapshotError> {
    let source = std::fs::read_to_string(path)?;
    serde_json::from_str(&source).map_err(SnapshotError::Json)
}

/// Validates manifest state, paths, file bytes, hashes, and sizes under a data root.
///
/// # Errors
///
/// Returns an error only when validation itself cannot run. Data problems are returned in
/// the report so callers can persist them before rejecting a seal.
pub fn validate_manifest(
    manifest: &DataSnapshotManifest,
    data_root: &Path,
    generated_at: TimestampNs,
) -> Result<QualityReport, SnapshotError> {
    let mut report = QualityReport::new(
        manifest.snapshot_id,
        manifest.dataset_ref.clone(),
        generated_at,
    );
    let descriptor = descriptor_for_ref(&manifest.dataset_ref)?;
    if descriptor.fingerprint != manifest.dataset_schema_fingerprint {
        report.push(QualityViolation {
            severity: QualitySeverity::Fatal,
            code: QualityCode::SchemaMismatch,
            message: "manifest schema fingerprint does not match the dataset catalog".to_owned(),
            partition: None,
            row: None,
        });
    }
    if manifest.verify_hash().is_err() {
        report.push(QualityViolation {
            severity: QualitySeverity::Fatal,
            code: QualityCode::ManifestHashMismatch,
            message: "stored manifest hash does not match canonical content".to_owned(),
            partition: None,
            row: None,
        });
    }

    for partition in &manifest.partitions {
        report.violations.extend(validate_partition(
            partition,
            data_root,
            manifest.dataset_schema_fingerprint,
        )?);
    }
    Ok(report)
}

fn validate_partition(
    partition: &DatasetPartition,
    data_root: &Path,
    expected_schema: ContentHash,
) -> Result<Vec<QualityViolation>, SnapshotError> {
    let mut violations = Vec::new();
    if !is_safe_relative_uri(&partition.uri) {
        violations.push(partition_violation(
            partition,
            QualityCode::InvalidPartitionPath,
            "partition URI must be a safe relative path in local mode".to_owned(),
        ));
        return Ok(violations);
    }
    let path = data_root.join(&partition.uri);
    if !path.is_file() {
        violations.push(partition_violation(
            partition,
            QualityCode::MissingPartition,
            "partition file does not exist".to_owned(),
        ));
        return Ok(violations);
    }
    let metadata = path.metadata()?;
    if metadata.len() != partition.size_bytes {
        violations.push(partition_violation(
            partition,
            QualityCode::PartitionSizeMismatch,
            format!(
                "partition size mismatch: manifest={}, actual={}",
                partition.size_bytes,
                metadata.len()
            ),
        ));
    }
    if hash_file(&path)? != partition.content_hash {
        violations.push(partition_violation(
            partition,
            QualityCode::PartitionHashMismatch,
            "partition content hash does not match manifest".to_owned(),
        ));
    }

    let builder = match ParquetRecordBatchReaderBuilder::try_new(File::open(&path)?) {
        Ok(builder) => builder,
        Err(error) => {
            violations.push(partition_violation(
                partition,
                QualityCode::InvalidParquet,
                format!("partition is not readable Parquet: {error}"),
            ));
            return Ok(violations);
        }
    };
    let actual_rows = u64::try_from(builder.metadata().file_metadata().num_rows())
        .map_err(|_| SnapshotError::InvalidParquetRowCount)?;
    if actual_rows != partition.row_count {
        violations.push(partition_violation(
            partition,
            QualityCode::PartitionRowCountMismatch,
            format!(
                "partition row-count mismatch: manifest={}, actual={actual_rows}",
                partition.row_count
            ),
        ));
    }
    if fingerprint_arrow_schema(builder.schema())? != expected_schema {
        violations.push(partition_violation(
            partition,
            QualityCode::SchemaMismatch,
            "Parquet Arrow schema fingerprint does not match the manifest".to_owned(),
        ));
    }
    Ok(violations)
}

fn partition_violation(
    partition: &DatasetPartition,
    code: QualityCode,
    message: String,
) -> QualityViolation {
    QualityViolation {
        severity: QualitySeverity::Fatal,
        code,
        message,
        partition: Some(partition.uri.clone()),
        row: None,
    }
}

/// Streams a file through BLAKE3 without loading it fully into memory.
///
/// # Errors
///
/// Returns an error when the file cannot be opened or read.
pub fn hash_file(path: &Path) -> Result<ContentHash, SnapshotError> {
    let file = File::open(path)?;
    let mut reader = BufReader::new(file);
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0_u8; 64 * 1024];
    loop {
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(ContentHash::from_bytes(*hasher.finalize().as_bytes()))
}

pub(crate) fn is_safe_relative_uri(uri: &str) -> bool {
    let path = Path::new(uri);
    !uri.is_empty()
        && !uri.contains("://")
        && !path.is_absolute()
        && path
            .components()
            .all(|component| matches!(component, Component::Normal(_) | Component::CurDir))
}

/// Snapshot loading, hashing, or validation error.
#[derive(Debug, Error)]
pub enum SnapshotError {
    #[error("snapshot I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("snapshot JSON is invalid: {0}")]
    Json(serde_json::Error),
    #[error("snapshot canonicalization failed: {0}")]
    Canonical(CanonicalJsonError),
    #[error("data schema validation failed: {0}")]
    DataSchema(#[from] DataSchemaError),
    #[error("Parquet metadata validation failed: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error("Parquet row count cannot be represented as u64")]
    InvalidParquetRowCount,
    #[error("snapshot manifest hash is missing")]
    MissingManifestHash,
    #[error("snapshot manifest hash mismatch: stored={stored}, computed={computed}")]
    ManifestHashMismatch {
        stored: ContentHash,
        computed: ContentHash,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_uri_rejects_escape_and_absolute_paths() {
        assert!(is_safe_relative_uri("data/bars/part.parquet"));
        assert!(!is_safe_relative_uri("../locked-test/data.parquet"));
        assert!(!is_safe_relative_uri("/tmp/data.parquet"));
        assert!(!is_safe_relative_uri("s3://bucket/data.parquet"));
    }

    #[test]
    fn snapshot_lifecycle_prevents_reopening_sealed_content() {
        assert!(SnapshotState::Draft.can_transition_to(SnapshotState::Validating));
        assert!(SnapshotState::Validating.can_transition_to(SnapshotState::Sealed));
        assert!(SnapshotState::Sealed.can_transition_to(SnapshotState::Invalid));
        assert!(!SnapshotState::Sealed.can_transition_to(SnapshotState::Draft));
        assert!(!SnapshotState::Archived.can_transition_to(SnapshotState::Sealed));
    }
}
