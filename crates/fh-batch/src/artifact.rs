use std::{
    fs::{self, File},
    io::{self, Read},
    path::{Component, Path, PathBuf},
};

use arrow_array::RecordBatch;
use arrow_select::concat::concat_batches;
use fh_data::fingerprint_arrow_schema;
use fh_types::{CanonicalJsonError, ContentHash, ObjectId, canonical_json_bytes};
use parquet::{
    arrow::ArrowWriter,
    arrow::arrow_reader::ParquetRecordBatchReaderBuilder,
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Artifact lineage required by the public v1 manifest contract.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArtifactInputs {
    pub snapshot_manifest_hash: ContentHash,
    pub plan_hash: ContentHash,
    pub split_plan_hash: ContentHash,
    pub evaluation_plan_hash: ContentHash,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub simulation_policy_hash: Option<ContentHash>,
    pub engine_build_id: String,
}

/// Public artifact kind.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactType {
    FactorValues,
    Labels,
    Evaluation,
    ExperimentResult,
    ResearchReport,
    Checkpoint,
}

/// One immutable output object referenced by a manifest.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArtifactOutput {
    pub role: String,
    pub content_hash: ContentHash,
    pub uri: String,
    pub size_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_count: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_fingerprint: Option<ContentHash>,
}

/// Self-hashed, complete artifact commit record.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArtifactManifest {
    pub schema_version: String,
    pub artifact_type: ArtifactType,
    pub experiment_id: ObjectId,
    pub attempt_id: ObjectId,
    pub inputs: ArtifactInputs,
    pub outputs: Vec<ArtifactOutput>,
    pub complete: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_hash: Option<ContentHash>,
}

impl ArtifactManifest {
    fn computed_hash(&self) -> Result<ContentHash, ArtifactError> {
        let mut unhashed = self.clone();
        unhashed.manifest_hash = None;
        Ok(ContentHash::digest(&canonical_json_bytes(&unhashed)?))
    }

    fn seal_hash(&mut self) -> Result<(), ArtifactError> {
        self.manifest_hash = Some(self.computed_hash()?);
        Ok(())
    }

    /// Verifies the manifest identity and every referenced local output object.
    ///
    /// # Errors
    ///
    /// Returns an error for incomplete/tampered manifests, unsafe URIs, missing files,
    /// size/hash mismatches, or invalid JSON/hash operations.
    pub fn verify(&self, workspace: &Path) -> Result<(), ArtifactError> {
        if !self.complete {
            return Err(ArtifactError::IncompleteManifest);
        }
        let expected = self
            .manifest_hash
            .ok_or(ArtifactError::MissingManifestHash)?;
        let actual = self.computed_hash()?;
        if actual != expected {
            return Err(ArtifactError::ManifestHashMismatch { expected, actual });
        }
        for output in &self.outputs {
            if !safe_relative_uri(&output.uri) {
                return Err(ArtifactError::UnsafeOutputUri(output.uri.clone()));
            }
            let path = workspace.join(&output.uri);
            let metadata = path.metadata()?;
            if metadata.len() != output.size_bytes {
                return Err(ArtifactError::OutputSizeMismatch(output.uri.clone()));
            }
            if hash_file(&path)? != output.content_hash {
                return Err(ArtifactError::OutputHashMismatch(output.uri.clone()));
            }
        }
        Ok(())
    }
}

/// Paths and manifest returned only after atomic publication succeeds.
#[derive(Clone, Debug)]
pub struct PublishedArtifact {
    pub manifest: ArtifactManifest,
    pub manifest_path: PathBuf,
}

/// One output staged into an immutable artifact commit.
#[derive(Clone, Copy, Debug)]
pub enum ArtifactPayload<'a> {
    /// Arrow rows encoded as ZSTD Parquet.
    Parquet {
        role: &'a str,
        file_name: &'a str,
        batch: &'a RecordBatch,
    },
    /// Canonical or otherwise deterministic JSON bytes.
    Json {
        role: &'a str,
        file_name: &'a str,
        bytes: &'a [u8],
    },
}

/// Writes factor values to staged ZSTD Parquet and atomically publishes a complete manifest.
///
/// The destination is derived exclusively from validated object IDs. Existing destinations
/// are never overwritten.
///
/// # Errors
///
/// Returns an error for existing attempt destinations, filesystem/Parquet/schema/hash
/// failures, unsafe generated paths, or row-count overflow.
pub fn publish_factor_artifact(
    workspace: &Path,
    experiment_id: ObjectId,
    attempt_id: ObjectId,
    inputs: ArtifactInputs,
    batch: &RecordBatch,
) -> Result<PublishedArtifact, ArtifactError> {
    publish_artifact(
        workspace,
        experiment_id,
        attempt_id,
        inputs,
        ArtifactType::FactorValues,
        &[ArtifactPayload::Parquet {
            role: "factor_values",
            file_name: "factor-values.parquet",
            batch,
        }],
    )
}

/// Atomically publishes a complete multi-output artifact.
///
/// All output names and roles are validated before staging. Existing attempt destinations are
/// never overwritten, and the returned manifest has already been re-verified from public paths.
///
/// # Errors
///
/// Returns an error for empty/duplicate/unsafe outputs, existing attempt destinations, or any
/// filesystem, Parquet, schema-fingerprint, serialization, or hash failure.
#[allow(clippy::too_many_lines)]
pub fn publish_artifact(
    workspace: &Path,
    experiment_id: ObjectId,
    attempt_id: ObjectId,
    inputs: ArtifactInputs,
    artifact_type: ArtifactType,
    payloads: &[ArtifactPayload<'_>],
) -> Result<PublishedArtifact, ArtifactError> {
    if payloads.is_empty() {
        return Err(ArtifactError::EmptyOutputs);
    }
    let mut roles = std::collections::BTreeSet::new();
    let mut file_names = std::collections::BTreeSet::new();
    for payload in payloads {
        let (role, file_name) = match payload {
            ArtifactPayload::Parquet {
                role, file_name, ..
            }
            | ArtifactPayload::Json {
                role, file_name, ..
            } => (*role, *file_name),
        };
        if !valid_role(role) {
            return Err(ArtifactError::InvalidOutputRole(role.to_owned()));
        }
        if !safe_file_name(file_name) {
            return Err(ArtifactError::UnsafeOutputUri(file_name.to_owned()));
        }
        if !roles.insert(role) {
            return Err(ArtifactError::DuplicateOutputRole(role.to_owned()));
        }
        if !file_names.insert(file_name) {
            return Err(ArtifactError::DuplicateOutputFile(file_name.to_owned()));
        }
    }
    let staging_parent = workspace.join("staging");
    fs::create_dir_all(&staging_parent)?;
    let staging_dir = staging_parent.join(attempt_id.to_string());
    fs::create_dir(&staging_dir).map_err(|error| {
        if error.kind() == io::ErrorKind::AlreadyExists {
            ArtifactError::AttemptAlreadyExists(attempt_id)
        } else {
            ArtifactError::Io(error)
        }
    })?;

    let relative_dir = PathBuf::from(format!(
        "artifacts/experiments/{experiment_id}/attempt={attempt_id}"
    ));
    let final_dir = workspace.join(&relative_dir);
    if final_dir.exists() {
        return Err(ArtifactError::AttemptAlreadyExists(attempt_id));
    }
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .build();
    let mut outputs = Vec::with_capacity(payloads.len());
    for payload in payloads {
        let (role, file_name, row_count, schema_fingerprint) = match payload {
            ArtifactPayload::Parquet {
                role,
                file_name,
                batch,
            } => {
                let staged = staging_dir.join(file_name);
                let mut writer = ArrowWriter::try_new(
                    File::create(&staged)?,
                    batch.schema(),
                    Some(properties.clone()),
                )?;
                writer.write(batch)?;
                writer.close()?;
                (
                    *role,
                    *file_name,
                    Some(u64::try_from(batch.num_rows()).map_err(|_| ArtifactError::RowOverflow)?),
                    Some(fingerprint_arrow_schema(batch.schema().as_ref())?),
                )
            }
            ArtifactPayload::Json {
                role,
                file_name,
                bytes,
            } => {
                fs::write(staging_dir.join(file_name), bytes)?;
                (*role, *file_name, None, None)
            }
        };
        let staged = staging_dir.join(file_name);
        outputs.push(ArtifactOutput {
            role: role.to_owned(),
            content_hash: hash_file(&staged)?,
            uri: portable_uri(&relative_dir.join(file_name))?,
            size_bytes: staged.metadata()?.len(),
            row_count,
            schema_fingerprint,
        });
    }
    let mut manifest = ArtifactManifest {
        schema_version: "1.0".to_owned(),
        artifact_type,
        experiment_id,
        attempt_id,
        inputs,
        outputs,
        complete: true,
        manifest_hash: None,
    };
    manifest.seal_hash()?;
    let staged_manifest = staging_dir.join("manifest.json");
    fs::write(&staged_manifest, serde_json::to_vec_pretty(&manifest)?)?;

    // Validate staged bytes against future public outputs before the atomic directory move.
    for (payload, output) in payloads.iter().zip(&manifest.outputs) {
        if !safe_relative_uri(&output.uri) {
            return Err(ArtifactError::UnsafeOutputUri(output.uri.clone()));
        }
        let file_name = match payload {
            ArtifactPayload::Parquet { file_name, .. }
            | ArtifactPayload::Json { file_name, .. } => file_name,
        };
        if hash_file(&staging_dir.join(file_name))? != output.content_hash {
            return Err(ArtifactError::OutputHashMismatch(output.uri.clone()));
        }
    }
    fs::create_dir_all(
        final_dir
            .parent()
            .ok_or(ArtifactError::MissingDestinationParent)?,
    )?;
    fs::rename(&staging_dir, &final_dir)?;
    let manifest_path = final_dir.join("manifest.json");
    manifest.verify(workspace)?;
    Ok(PublishedArtifact {
        manifest,
        manifest_path,
    })
}

/// Reads one verified Parquet output by manifest role.
///
/// Manifest identity and all output hashes are checked before any rows are returned. Row count and
/// Arrow schema fingerprint are then checked against the selected output entry.
///
/// # Errors
///
/// Returns an error for a tampered manifest, missing/duplicate role, malformed Parquet, or row/schema
/// metadata mismatch.
pub fn read_verified_parquet(
    workspace: &Path,
    manifest: &ArtifactManifest,
    role: &str,
) -> Result<RecordBatch, ArtifactError> {
    manifest.verify(workspace)?;
    let output = unique_output(manifest, role)?;
    let file = File::open(workspace.join(&output.uri))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let schema = builder.schema().clone();
    let reader = builder.build()?;
    let batches = reader.collect::<Result<Vec<_>, _>>()?;
    let batch = concat_batches(&schema, &batches)?;
    let row_count = u64::try_from(batch.num_rows()).map_err(|_| ArtifactError::RowOverflow)?;
    if output.row_count != Some(row_count) {
        return Err(ArtifactError::OutputRowCountMismatch(output.uri.clone()));
    }
    let fingerprint = fingerprint_arrow_schema(batch.schema().as_ref())?;
    if output.schema_fingerprint != Some(fingerprint) {
        return Err(ArtifactError::OutputSchemaMismatch(output.uri.clone()));
    }
    Ok(batch)
}

/// Reads and deserializes one verified JSON output by manifest role.
///
/// # Errors
///
/// Returns an error for manifest/output tampering, role mismatch, I/O, or JSON decoding failure.
pub fn read_verified_json<T: serde::de::DeserializeOwned>(
    workspace: &Path,
    manifest: &ArtifactManifest,
    role: &str,
) -> Result<T, ArtifactError> {
    manifest.verify(workspace)?;
    let output = unique_output(manifest, role)?;
    Ok(serde_json::from_slice(&fs::read(
        workspace.join(&output.uri),
    )?)?)
}

fn unique_output<'a>(
    manifest: &'a ArtifactManifest,
    role: &str,
) -> Result<&'a ArtifactOutput, ArtifactError> {
    let mut outputs = manifest.outputs.iter().filter(|output| output.role == role);
    let output = outputs
        .next()
        .ok_or_else(|| ArtifactError::MissingOutputRole(role.to_owned()))?;
    if outputs.next().is_some() {
        return Err(ArtifactError::DuplicateOutputRole(role.to_owned()));
    }
    Ok(output)
}

fn valid_role(role: &str) -> bool {
    let mut bytes = role.bytes();
    bytes.next().is_some_and(|first| first.is_ascii_lowercase())
        && bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

fn safe_file_name(file_name: &str) -> bool {
    let path = Path::new(file_name);
    safe_relative_path(path) && path.components().count() == 1 && file_name != "manifest.json"
}

/// Persistent cache index entry keyed by the canonical execution inputs.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArtifactCacheEntry {
    pub experiment_key: ContentHash,
    pub inputs: ArtifactInputs,
    pub manifest_uri: String,
    pub manifest_hash: ContentHash,
}

/// Local content-addressed artifact cache index.
#[derive(Clone, Debug)]
pub struct LocalArtifactCache {
    workspace: PathBuf,
}

impl LocalArtifactCache {
    /// Opens a cache rooted at a Factor Harness workspace.
    #[must_use]
    pub fn new(workspace: impl Into<PathBuf>) -> Self {
        Self {
            workspace: workspace.into(),
        }
    }

    /// Computes the idempotent experiment key from all execution inputs.
    ///
    /// # Errors
    ///
    /// Returns an error only if canonical serialization fails.
    pub fn experiment_key(inputs: &ArtifactInputs) -> Result<ContentHash, ArtifactError> {
        Ok(ContentHash::digest(&canonical_json_bytes(inputs)?))
    }

    /// Registers a verified manifest without overwriting a conflicting cache fact.
    ///
    /// # Errors
    ///
    /// Returns an error for unverified manifests, unsafe/non-workspace paths, conflicts,
    /// or filesystem/serialization failures.
    pub fn register(
        &self,
        inputs: &ArtifactInputs,
        published: &PublishedArtifact,
    ) -> Result<ArtifactCacheEntry, ArtifactError> {
        published.manifest.verify(&self.workspace)?;
        if &published.manifest.inputs != inputs {
            return Err(ArtifactError::CacheInputsMismatch);
        }
        let relative_manifest = published
            .manifest_path
            .strip_prefix(&self.workspace)
            .map_err(|_| ArtifactError::ManifestOutsideWorkspace)?;
        let manifest_uri = portable_uri(relative_manifest)?;
        let entry = ArtifactCacheEntry {
            experiment_key: Self::experiment_key(inputs)?,
            inputs: inputs.clone(),
            manifest_uri,
            manifest_hash: published
                .manifest
                .manifest_hash
                .ok_or(ArtifactError::MissingManifestHash)?,
        };
        let path = self.entry_path(entry.experiment_key);
        if path.exists() {
            let existing: ArtifactCacheEntry = serde_json::from_slice(&fs::read(path)?)?;
            if existing == entry {
                return Ok(existing);
            }
            return Err(ArtifactError::CacheKeyConflict(entry.experiment_key));
        }
        let parent = path
            .parent()
            .ok_or(ArtifactError::MissingDestinationParent)?;
        fs::create_dir_all(parent)?;
        let staged = parent.join(format!(".{}.staged", ObjectId::new()));
        fs::write(&staged, canonical_json_bytes(&entry)?)?;
        fs::rename(staged, path)?;
        Ok(entry)
    }

    /// Resolves and re-verifies a cached manifest.
    ///
    /// # Errors
    ///
    /// Returns an error for corrupt index/manifests or output tampering. Missing keys return
    /// `Ok(None)`.
    pub fn lookup(
        &self,
        inputs: &ArtifactInputs,
    ) -> Result<Option<ArtifactManifest>, ArtifactError> {
        let key = Self::experiment_key(inputs)?;
        let path = self.entry_path(key);
        if !path.exists() {
            return Ok(None);
        }
        let entry: ArtifactCacheEntry = serde_json::from_slice(&fs::read(path)?)?;
        if entry.experiment_key != key || entry.inputs != *inputs {
            return Err(ArtifactError::CacheKeyConflict(key));
        }
        if !safe_relative_uri(&entry.manifest_uri) {
            return Err(ArtifactError::UnsafeOutputUri(entry.manifest_uri));
        }
        let manifest: ArtifactManifest =
            serde_json::from_slice(&fs::read(self.workspace.join(&entry.manifest_uri))?)?;
        if manifest.manifest_hash != Some(entry.manifest_hash) {
            return Err(ArtifactError::CacheManifestMismatch);
        }
        manifest.verify(&self.workspace)?;
        Ok(Some(manifest))
    }

    fn entry_path(&self, key: ContentHash) -> PathBuf {
        let encoded = key.to_string();
        self.workspace.join("artifacts/cache").join(format!(
            "{}.json",
            encoded.strip_prefix("blake3:").unwrap_or(&encoded)
        ))
    }
}

fn portable_uri(path: &Path) -> Result<String, ArtifactError> {
    if !safe_relative_path(path) {
        return Err(ArtifactError::UnsafeOutputUri(
            path.to_string_lossy().into_owned(),
        ));
    }
    Ok(path.to_string_lossy().replace('\\', "/"))
}

fn safe_relative_uri(uri: &str) -> bool {
    safe_relative_path(Path::new(uri))
}

fn safe_relative_path(path: &Path) -> bool {
    !path.as_os_str().is_empty()
        && !path.is_absolute()
        && path
            .components()
            .all(|component| matches!(component, Component::Normal(_)))
}

fn hash_file(path: &Path) -> Result<ContentHash, ArtifactError> {
    let mut file = File::open(path)?;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0_u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(ContentHash::from_bytes(*hasher.finalize().as_bytes()))
}

/// Artifact publication, verification, or cache failure.
#[derive(Debug, Error)]
pub enum ArtifactError {
    #[error("artifact I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("artifact Parquet write failed: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error("artifact Arrow read failed: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error("artifact schema fingerprint failed: {0}")]
    Schema(#[from] fh_data::DataSchemaError),
    #[error("artifact canonical JSON failed: {0}")]
    Canonical(#[from] CanonicalJsonError),
    #[error("artifact JSON failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("attempt {0} already has staging or published content")]
    AttemptAlreadyExists(ObjectId),
    #[error("artifact manifest is incomplete")]
    IncompleteManifest,
    #[error("artifact manifest is missing manifest_hash")]
    MissingManifestHash,
    #[error("manifest hash mismatch: expected {expected}, computed {actual}")]
    ManifestHashMismatch {
        expected: ContentHash,
        actual: ContentHash,
    },
    #[error("unsafe artifact output URI '{0}'")]
    UnsafeOutputUri(String),
    #[error("artifact output size mismatch for '{0}'")]
    OutputSizeMismatch(String),
    #[error("artifact output hash mismatch for '{0}'")]
    OutputHashMismatch(String),
    #[error("artifact row count overflow")]
    RowOverflow,
    #[error("artifact requires at least one output")]
    EmptyOutputs,
    #[error("invalid artifact output role '{0}'")]
    InvalidOutputRole(String),
    #[error("duplicate artifact output role '{0}'")]
    DuplicateOutputRole(String),
    #[error("duplicate artifact output file '{0}'")]
    DuplicateOutputFile(String),
    #[error("artifact output role '{0}' is missing")]
    MissingOutputRole(String),
    #[error("artifact row count mismatch for '{0}'")]
    OutputRowCountMismatch(String),
    #[error("artifact schema fingerprint mismatch for '{0}'")]
    OutputSchemaMismatch(String),
    #[error("artifact destination has no parent")]
    MissingDestinationParent,
    #[error("artifact manifest is outside the configured workspace")]
    ManifestOutsideWorkspace,
    #[error("artifact cache inputs do not match the manifest")]
    CacheInputsMismatch,
    #[error("artifact cache key {0} already refers to different content")]
    CacheKeyConflict(ContentHash),
    #[error("artifact cache manifest hash does not match its index")]
    CacheManifestMismatch,
}

#[cfg(test)]
mod tests {
    use std::{io::Write, sync::Arc};

    use arrow_array::{Float64Array, UInt64Array};
    use arrow_schema::{DataType, Field, Schema};

    use super::*;

    fn inputs() -> ArtifactInputs {
        ArtifactInputs {
            snapshot_manifest_hash: ContentHash::digest(b"snapshot"),
            plan_hash: ContentHash::digest(b"plan"),
            split_plan_hash: ContentHash::digest(b"split"),
            evaluation_plan_hash: ContentHash::digest(b"evaluation"),
            simulation_policy_hash: None,
            engine_build_id: "test-build".to_owned(),
        }
    }

    fn batch() -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("instrument_id", DataType::UInt64, false),
                Field::new("value_f64", DataType::Float64, true),
            ])),
            vec![
                Arc::new(UInt64Array::from(vec![1, 2])),
                Arc::new(Float64Array::from(vec![Some(0.1), None])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn staged_artifact_is_verified_published_and_cacheable() {
        let workspace = tempfile::tempdir().unwrap();
        let lineage = inputs();
        let published = publish_factor_artifact(
            workspace.path(),
            ObjectId::new(),
            ObjectId::new(),
            lineage.clone(),
            &batch(),
        )
        .unwrap();
        published.manifest.verify(workspace.path()).unwrap();
        assert!(published.manifest_path.exists());

        let cache = LocalArtifactCache::new(workspace.path());
        let first = cache.register(&lineage, &published).unwrap();
        let second = cache.register(&lineage, &published).unwrap();
        assert_eq!(first, second);
        assert_eq!(cache.lookup(&lineage).unwrap(), Some(published.manifest));
    }

    #[test]
    fn published_output_tampering_is_detected() {
        let workspace = tempfile::tempdir().unwrap();
        let published = publish_factor_artifact(
            workspace.path(),
            ObjectId::new(),
            ObjectId::new(),
            inputs(),
            &batch(),
        )
        .unwrap();
        let output_path = workspace.path().join(&published.manifest.outputs[0].uri);
        File::options()
            .append(true)
            .open(output_path)
            .unwrap()
            .write_all(b"tampered")
            .unwrap();
        assert!(published.manifest.verify(workspace.path()).is_err());
    }
}
