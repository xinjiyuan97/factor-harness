use std::{collections::BTreeMap, fs::File, path::Path};

use arrow_array::{Array, BooleanArray, RecordBatch, TimestampNanosecondArray};
use arrow_schema::ArrowError;
use arrow_select::filter::filter_record_batch;
use fh_types::TimestampNs;
use parquet::arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder};
use serde_json::Value;
use thiserror::Error;

use crate::{
    DataSchemaError, DataSnapshotManifest, SnapshotError, SnapshotState, descriptor_for_ref,
    fingerprint_arrow_schema,
};

/// Authorized local scan with projection and point-in-time filters.
#[derive(Clone, Debug)]
pub struct ScanRequest {
    /// Empty means all registered fields.
    pub projection: Vec<String>,
    /// Equality filters applied to manifest partition values before opening files.
    pub partition_equals: BTreeMap<String, Value>,
    /// Inclusive event-time lower bound.
    pub event_time_start: Option<TimestampNs>,
    /// Exclusive event-time upper bound.
    pub event_time_end: Option<TimestampNs>,
    /// Maximum information availability time for point-in-time reads.
    pub decision_time: Option<TimestampNs>,
    /// Maximum Arrow rows yielded by one reader batch.
    pub batch_size: usize,
}

impl Default for ScanRequest {
    fn default() -> Self {
        Self {
            projection: Vec::new(),
            partition_equals: BTreeMap::new(),
            event_time_start: None,
            event_time_end: None,
            decision_time: None,
            batch_size: 8192,
        }
    }
}

/// Materialized local scan result and pruning evidence.
#[derive(Debug)]
pub struct ScanOutput {
    pub batches: Vec<RecordBatch>,
    pub partitions_scanned: usize,
    pub partitions_pruned: usize,
    pub rows_read: u64,
    pub rows_returned: u64,
}

/// Scans a sealed local snapshot using manifest-first pruning and Arrow row filters.
///
/// # Errors
///
/// Returns an error for invalid requests, unsafe manifests, schema/hash mismatches, I/O,
/// unreadable Parquet, or Arrow filter/projection failures.
pub fn scan_snapshot(
    manifest: &DataSnapshotManifest,
    data_root: &Path,
    request: &ScanRequest,
) -> Result<ScanOutput, ScanError> {
    validate_request(manifest, request)?;
    let descriptor = descriptor_for_ref(&manifest.dataset_ref)?;
    if descriptor.fingerprint != manifest.dataset_schema_fingerprint {
        return Err(ScanError::SchemaFingerprintMismatch);
    }

    let requested_fields = requested_fields(&descriptor.schema, &request.projection)?;
    let filter_fields = filter_fields(&descriptor.schema, request)?;
    let mut read_fields = requested_fields.clone();
    for index in filter_fields {
        if !read_fields.contains(&index) {
            read_fields.push(index);
        }
    }
    read_fields.sort_unstable();

    let mut output = ScanOutput {
        batches: Vec::new(),
        partitions_scanned: 0,
        partitions_pruned: 0,
        rows_read: 0,
        rows_returned: 0,
    };
    for partition in &manifest.partitions {
        if partition_pruned(partition, request) {
            output.partitions_pruned += 1;
            continue;
        }
        output.partitions_scanned += 1;
        if !crate::snapshot::is_safe_relative_uri(&partition.uri) {
            return Err(ScanError::UnsafePartitionUri(partition.uri.clone()));
        }
        let path = data_root.join(&partition.uri);
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
        if fingerprint_arrow_schema(builder.schema())? != manifest.dataset_schema_fingerprint {
            return Err(ScanError::SchemaFingerprintMismatch);
        }
        let projection = ProjectionMask::roots(builder.parquet_schema(), read_fields.clone());
        let reader = builder
            .with_batch_size(request.batch_size)
            .with_projection(projection)
            .build()?;
        for batch in reader {
            let batch = batch?;
            output.rows_read = checked_rows(output.rows_read, batch.num_rows())?;
            let filtered = filter_batch(batch, request)?;
            let projected = project_requested(&filtered, &requested_fields, &read_fields)?;
            output.rows_returned = checked_rows(output.rows_returned, projected.num_rows())?;
            if projected.num_rows() > 0 {
                output.batches.push(projected);
            }
        }
    }
    Ok(output)
}

fn validate_request(
    manifest: &DataSnapshotManifest,
    request: &ScanRequest,
) -> Result<(), ScanError> {
    if manifest.state != SnapshotState::Sealed {
        return Err(ScanError::SnapshotNotSealed);
    }
    manifest.verify_hash()?;
    if request.batch_size == 0 {
        return Err(ScanError::InvalidBatchSize);
    }
    if let (Some(start), Some(end)) = (request.event_time_start, request.event_time_end)
        && start >= end
    {
        return Err(ScanError::InvalidTimeRange);
    }
    Ok(())
}

fn requested_fields(
    schema: &arrow_schema::Schema,
    projection: &[String],
) -> Result<Vec<usize>, ScanError> {
    if projection.is_empty() {
        return Ok((0..schema.fields().len()).collect());
    }
    let mut indices = Vec::with_capacity(projection.len());
    for name in projection {
        let index = schema
            .index_of(name)
            .map_err(|_| ScanError::UnknownField(name.clone()))?;
        if indices.contains(&index) {
            return Err(ScanError::DuplicateField(name.clone()));
        }
        indices.push(index);
    }
    Ok(indices)
}

fn filter_fields(
    schema: &arrow_schema::Schema,
    request: &ScanRequest,
) -> Result<Vec<usize>, ScanError> {
    let mut fields = Vec::new();
    if request.event_time_start.is_some() || request.event_time_end.is_some() {
        fields.push(
            schema
                .index_of("event_time")
                .map_err(|_| ScanError::MissingFilterField("event_time"))?,
        );
    }
    if request.decision_time.is_some() {
        fields.push(
            schema
                .index_of("available_at")
                .map_err(|_| ScanError::MissingFilterField("available_at"))?,
        );
    }
    Ok(fields)
}

fn partition_pruned(partition: &crate::DatasetPartition, request: &ScanRequest) -> bool {
    if request
        .partition_equals
        .iter()
        .any(|(key, expected)| partition.partition_values.get(key) != Some(expected))
    {
        return true;
    }
    if let (Some(start), Some(maximum)) = (request.event_time_start, partition.max_event_time)
        && maximum < start
    {
        return true;
    }
    if let (Some(end), Some(minimum)) = (request.event_time_end, partition.min_event_time)
        && minimum >= end
    {
        return true;
    }
    false
}

fn filter_batch(batch: RecordBatch, request: &ScanRequest) -> Result<RecordBatch, ScanError> {
    if request.event_time_start.is_none()
        && request.event_time_end.is_none()
        && request.decision_time.is_none()
    {
        return Ok(batch);
    }
    let event_time = timestamp_column(&batch, "event_time");
    let available_at = timestamp_column(&batch, "available_at");
    let predicate = (0..batch.num_rows())
        .map(|row| {
            Some(
                within_event_range(event_time, row, request)
                    && available_by_decision(available_at, row, request),
            )
        })
        .collect::<BooleanArray>();
    filter_record_batch(&batch, &predicate).map_err(ScanError::Arrow)
}

fn timestamp_column<'a>(
    batch: &'a RecordBatch,
    name: &'static str,
) -> Option<&'a TimestampNanosecondArray> {
    batch
        .column_by_name(name)
        .and_then(|column| column.as_any().downcast_ref())
}

fn within_event_range(
    event_time: Option<&TimestampNanosecondArray>,
    row: usize,
    request: &ScanRequest,
) -> bool {
    if request.event_time_start.is_none() && request.event_time_end.is_none() {
        return true;
    }
    let Some(event_time) = event_time else {
        return false;
    };
    if event_time.is_null(row) {
        return false;
    }
    let value = event_time.value(row);
    request
        .event_time_start
        .is_none_or(|start| value >= start.unix_nanos())
        && request
            .event_time_end
            .is_none_or(|end| value < end.unix_nanos())
}

fn available_by_decision(
    available_at: Option<&TimestampNanosecondArray>,
    row: usize,
    request: &ScanRequest,
) -> bool {
    let Some(decision_time) = request.decision_time else {
        return true;
    };
    let Some(available_at) = available_at else {
        return false;
    };
    !available_at.is_null(row) && available_at.value(row) <= decision_time.unix_nanos()
}

fn project_requested(
    batch: &RecordBatch,
    requested_schema_indices: &[usize],
    read_schema_indices: &[usize],
) -> Result<RecordBatch, ScanError> {
    let positions = requested_schema_indices
        .iter()
        .map(|requested| {
            read_schema_indices
                .iter()
                .position(|actual| actual == requested)
                .ok_or(ScanError::ProjectionInvariant)
        })
        .collect::<Result<Vec<_>, _>>()?;
    batch.project(&positions).map_err(ScanError::Arrow)
}

fn checked_rows(current: u64, additional: usize) -> Result<u64, ScanError> {
    current
        .checked_add(u64::try_from(additional).map_err(|_| ScanError::RowCountOverflow)?)
        .ok_or(ScanError::RowCountOverflow)
}

/// Local snapshot scan failure.
#[derive(Debug, Error)]
pub enum ScanError {
    #[error("snapshot must be sealed before scanning")]
    SnapshotNotSealed,
    #[error("scan batch size must be greater than zero")]
    InvalidBatchSize,
    #[error("event_time_start must be earlier than event_time_end")]
    InvalidTimeRange,
    #[error("unknown projected field '{0}'")]
    UnknownField(String),
    #[error("duplicate projected field '{0}'")]
    DuplicateField(String),
    #[error("dataset is missing required filter field '{0}'")]
    MissingFilterField(&'static str),
    #[error("partition URI is unsafe: '{0}'")]
    UnsafePartitionUri(String),
    #[error("manifest or Parquet schema fingerprint mismatch")]
    SchemaFingerprintMismatch,
    #[error("projection mapping invariant failed")]
    ProjectionInvariant,
    #[error("scan row count overflow")]
    RowCountOverflow,
    #[error("snapshot validation failed: {0}")]
    Snapshot(#[from] SnapshotError),
    #[error("data schema error: {0}")]
    Schema(#[from] DataSchemaError),
    #[error("scan I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("Parquet scan failed: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error("Arrow scan failed: {0}")]
    Arrow(#[from] ArrowError),
}
