use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::{Path, PathBuf},
};

use arrow_array::{Array, RecordBatch, TimestampNanosecondArray};
use arrow_csv::ReaderBuilder;
use arrow_schema::ArrowError;
use fh_types::{CanonicalJsonError, ContentHash, ObjectId, TimestampNs, canonical_json_bytes};
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};
use serde::Serialize;
use serde_json::json;
use thiserror::Error;

use crate::{
    BuiltinDataset, DataSchemaError, DataSnapshotManifest, DatasetPartition, QualityReport,
    SnapshotError, SnapshotState, descriptor_for_ref,
};

/// One materialized golden dataset and its sealed manifest location.
#[derive(Clone, Debug, Serialize)]
pub struct GoldenDataset {
    pub dataset_ref: String,
    pub snapshot_id: ObjectId,
    pub manifest_path: PathBuf,
    pub partition_path: PathBuf,
    pub row_count: u64,
}

/// Result of materializing all checked-in CSV source fixtures.
#[derive(Clone, Debug, Serialize)]
pub struct GoldenMaterialization {
    pub datasets: Vec<GoldenDataset>,
}

/// Converts the human-auditable market CSV fixtures to Parquet and sealed manifests.
///
/// # Errors
///
/// Returns an error for missing/invalid CSV input, schema or quality failures, Parquet
/// writing errors, or atomic artifact publication failures.
pub fn materialize_golden_fixtures(
    source_dir: &Path,
    workspace: &Path,
) -> Result<GoldenMaterialization, FixtureError> {
    let mut datasets = Vec::new();
    for dataset in [
        BuiltinDataset::Bars1d,
        BuiltinDataset::Bars1m,
        BuiltinDataset::Trades,
        BuiltinDataset::Quotes,
    ] {
        datasets.push(materialize_dataset(source_dir, workspace, dataset)?);
    }
    Ok(GoldenMaterialization { datasets })
}

fn materialize_dataset(
    source_dir: &Path,
    workspace: &Path,
    dataset: BuiltinDataset,
) -> Result<GoldenDataset, FixtureError> {
    let descriptor = descriptor_for_ref(dataset.resource_ref())?;
    let fixture_name = dataset
        .fixture_name()
        .ok_or(FixtureError::MissingFixtureName)?;
    let input_path = source_dir.join(fixture_name);
    let dataset_name = dataset_directory(dataset);
    let relative_partition = PathBuf::from(format!(
        "data/{dataset_name}/schema=1/venue=XSHG/trading_date=2026-08-13/part-0000.parquet"
    ));
    let partition_path = workspace.join(&relative_partition);
    if let Some(parent) = partition_path.parent() {
        fs::create_dir_all(parent)?;
    }

    let input = File::open(&input_path)?;
    let reader = ReaderBuilder::new(descriptor.schema.clone())
        .with_header(true)
        .with_header_validation(true)
        .with_batch_size(1024)
        .build(input)?;
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .build();
    let output = File::create(&partition_path)?;
    let mut writer = ArrowWriter::try_new(output, descriptor.schema.clone(), Some(properties))?;
    let snapshot_id = ObjectId::new();
    let generated_at = TimestampNs::parse("2026-08-14T10:10:00Z")?;
    let mut quality = QualityReport::new(snapshot_id, dataset.resource_ref(), generated_at);
    let mut row_count = 0_u64;
    let mut min_event_time: Option<i64> = None;
    let mut max_event_time: Option<i64> = None;

    for batch in reader {
        let batch = batch?;
        let partition_label = relative_partition.to_string_lossy();
        quality
            .violations
            .extend(crate::quality::validate_record_batch(
                &descriptor,
                &batch,
                &partition_label,
            ));
        update_time_bounds(&batch, &mut min_event_time, &mut max_event_time);
        row_count = row_count
            .checked_add(
                u64::try_from(batch.num_rows()).map_err(|_| FixtureError::RowCountOverflow)?,
            )
            .ok_or(FixtureError::RowCountOverflow)?;
        writer.write(&batch)?;
    }
    writer.close()?;

    if quality.blocks_strict_seal() {
        return Err(FixtureError::QualityFailed(quality));
    }

    let content_hash = crate::snapshot::hash_file(&partition_path)?;
    let size_bytes = partition_path.metadata()?.len();
    let partition = DatasetPartition {
        uri: relative_partition.to_string_lossy().replace('\\', "/"),
        content_hash,
        size_bytes,
        row_count,
        min_event_time: min_event_time.map(TimestampNs::from_unix_nanos),
        max_event_time: max_event_time.map(TimestampNs::from_unix_nanos),
        partition_values: BTreeMap::from([
            ("venue".to_owned(), json!("XSHG")),
            ("trading_date".to_owned(), json!("2026-08-13")),
        ]),
    };

    let manifest_path = publish_snapshot(
        workspace,
        dataset,
        &descriptor,
        snapshot_id,
        generated_at,
        partition,
        &quality,
    )?;

    Ok(GoldenDataset {
        dataset_ref: dataset.resource_ref().to_owned(),
        snapshot_id,
        manifest_path,
        partition_path,
        row_count,
    })
}

fn publish_snapshot(
    workspace: &Path,
    dataset: BuiltinDataset,
    descriptor: &crate::ArrowSchemaDescriptor,
    snapshot_id: ObjectId,
    generated_at: TimestampNs,
    partition: DatasetPartition,
    quality: &QualityReport,
) -> Result<PathBuf, FixtureError> {
    let snapshot_dir = workspace.join("snapshots").join(snapshot_id.to_string());
    fs::create_dir_all(&snapshot_dir)?;
    let quality_bytes = canonical_json_bytes(quality)?;
    let quality_hash = ContentHash::digest(&quality_bytes);
    write_atomic(&snapshot_dir.join("quality-report.json"), &quality_bytes)?;

    let mut manifest = DataSnapshotManifest {
        schema_version: "1.0".to_owned(),
        snapshot_id,
        dataset_ref: dataset.resource_ref().to_owned(),
        dataset_schema_fingerprint: descriptor.fingerprint,
        state: SnapshotState::Sealed,
        created_at: TimestampNs::parse("2026-08-14T10:00:00Z")?,
        sealed_at: Some(generated_at),
        calendar_ref: Some("calendar:xshg@2026.1".to_owned()),
        instrument_master_snapshot_id: None,
        supersedes: None,
        ordering: descriptor
            .ordering
            .iter()
            .map(ToString::to_string)
            .collect(),
        partitions: vec![partition],
        quality_report_ref: quality_hash,
        manifest_hash: None,
    };
    manifest.seal_hash()?;
    let manifest_path = snapshot_dir.join("manifest.json");
    write_atomic(&manifest_path, &serde_json::to_vec_pretty(&manifest)?)?;
    Ok(manifest_path)
}

fn update_time_bounds(batch: &RecordBatch, minimum: &mut Option<i64>, maximum: &mut Option<i64>) {
    let Some(event_time) = batch
        .column_by_name("event_time")
        .and_then(|column| column.as_any().downcast_ref::<TimestampNanosecondArray>())
    else {
        return;
    };
    for row in 0..event_time.len() {
        if event_time.is_null(row) {
            continue;
        }
        let value = event_time.value(row);
        *minimum = Some(minimum.map_or(value, |current| current.min(value)));
        *maximum = Some(maximum.map_or(value, |current| current.max(value)));
    }
}

fn dataset_directory(dataset: BuiltinDataset) -> &'static str {
    match dataset {
        BuiltinDataset::InstrumentMaster => "instrument_master",
        BuiltinDataset::FundamentalsPit => "fundamentals_pit",
        BuiltinDataset::UniverseMembership => "universe_membership",
        BuiltinDataset::CorporateActions => "corporate_actions",
        BuiltinDataset::Bars1d => "bars_1d",
        BuiltinDataset::Bars1m => "bars_1m",
        BuiltinDataset::Trades => "trades",
        BuiltinDataset::Quotes => "quotes",
        BuiltinDataset::NewsEvents => "news_events",
        BuiltinDataset::PolicyEvents => "policy_events",
        BuiltinDataset::EventEntityLinks => "event_entity_links",
        BuiltinDataset::EventSignals => "event_signals",
        BuiltinDataset::EventFeatures => "event_features",
    }
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), FixtureError> {
    let parent = path.parent().ok_or(FixtureError::MissingParent)?;
    fs::create_dir_all(parent)?;
    let temporary = parent.join(format!(".staged-{}", ObjectId::new()));
    fs::write(&temporary, bytes)?;
    fs::rename(&temporary, path)?;
    Ok(())
}

/// Golden data materialization failure.
#[derive(Debug, Error)]
pub enum FixtureError {
    #[error("fixture I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("Arrow CSV or array operation failed: {0}")]
    Arrow(#[from] ArrowError),
    #[error("Parquet operation failed: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error("data schema error: {0}")]
    Schema(#[from] DataSchemaError),
    #[error("snapshot operation failed: {0}")]
    Snapshot(#[from] SnapshotError),
    #[error("canonical JSON failed: {0}")]
    Canonical(#[from] CanonicalJsonError),
    #[error("JSON serialization failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid fixture timestamp: {0}")]
    Timestamp(#[from] fh_types::TimestampError),
    #[error("built-in dataset is missing a fixture filename")]
    MissingFixtureName,
    #[error("artifact path is missing a parent directory")]
    MissingParent,
    #[error("fixture row count overflow")]
    RowCountOverflow,
    #[error("golden fixture failed strict quality validation")]
    QualityFailed(QualityReport),
}
