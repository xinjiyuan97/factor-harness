use arrow_array::{Array, Int64Array, RecordBatch, TimestampNanosecondArray};
use fh_types::{ObjectId, TimestampNs};
use serde::{Deserialize, Serialize};

use crate::{ArrowSchemaDescriptor, BuiltinDataset};

/// Severity of a deterministic data-quality observation.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QualitySeverity {
    Info,
    Warning,
    Error,
    Fatal,
}

/// Stable machine-readable quality codes introduced by schema v1.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum QualityCode {
    SchemaMismatch,
    EventAfterAvailable,
    ReceiveBeforeEvent,
    AvailableBeforeReceive,
    InvalidBarInterval,
    InvalidBarPriceRange,
    InvalidQuantity,
    CrossedOrLockedQuote,
    MissingQuotePair,
    UnsortedInput,
    ManifestHashMismatch,
    MissingPartition,
    PartitionHashMismatch,
    PartitionSizeMismatch,
    PartitionRowCountMismatch,
    InvalidParquet,
    InvalidPartitionPath,
}

/// A single quality violation with a stable location.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct QualityViolation {
    pub severity: QualitySeverity,
    pub code: QualityCode,
    pub message: String,
    pub partition: Option<String>,
    pub row: Option<u64>,
}

/// Deterministic report produced before a snapshot can be sealed.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct QualityReport {
    pub schema_version: String,
    pub report_id: ObjectId,
    pub snapshot_id: ObjectId,
    pub dataset_ref: String,
    pub generated_at: TimestampNs,
    pub violations: Vec<QualityViolation>,
}

impl QualityReport {
    /// Creates an empty report for a snapshot validation pass.
    #[must_use]
    pub fn new(
        snapshot_id: ObjectId,
        dataset_ref: impl Into<String>,
        generated_at: TimestampNs,
    ) -> Self {
        Self {
            schema_version: "1.0".to_owned(),
            report_id: ObjectId::new(),
            snapshot_id,
            dataset_ref: dataset_ref.into(),
            generated_at,
            violations: Vec::new(),
        }
    }

    /// Appends a violation.
    pub fn push(&mut self, violation: QualityViolation) {
        self.violations.push(violation);
    }

    /// Returns true when strict sealing must be rejected.
    #[must_use]
    pub fn blocks_strict_seal(&self) -> bool {
        self.violations
            .iter()
            .any(|violation| violation.severity >= QualitySeverity::Error)
    }

    /// Counts violations at one severity.
    #[must_use]
    pub fn count(&self, severity: QualitySeverity) -> usize {
        self.violations
            .iter()
            .filter(|violation| violation.severity == severity)
            .count()
    }
}

/// Applies deterministic row-level checks to one Arrow record batch.
#[must_use]
pub fn validate_record_batch(
    descriptor: &ArrowSchemaDescriptor,
    batch: &RecordBatch,
    partition: &str,
) -> Vec<QualityViolation> {
    let mut violations = Vec::new();
    if batch.schema().fields() != descriptor.schema.fields() {
        violations.push(violation(
            QualitySeverity::Fatal,
            QualityCode::SchemaMismatch,
            "record batch fields do not match the registered Arrow schema",
            partition,
            None,
        ));
        return violations;
    }

    validate_common_time(batch, partition, &mut violations);
    match descriptor.dataset {
        BuiltinDataset::Bars1d | BuiltinDataset::Bars1m => {
            validate_bars(batch, partition, &mut violations);
        }
        BuiltinDataset::Trades => validate_trades(batch, partition, &mut violations),
        BuiltinDataset::Quotes => validate_quotes(batch, partition, &mut violations),
        BuiltinDataset::InstrumentMaster
        | BuiltinDataset::FundamentalsPit
        | BuiltinDataset::UniverseMembership
        | BuiltinDataset::CorporateActions
        | BuiltinDataset::NewsEvents
        | BuiltinDataset::PolicyEvents
        | BuiltinDataset::EventEntityLinks
        | BuiltinDataset::EventSignals
        | BuiltinDataset::EventFeatures => {}
    }
    violations
}

fn validate_common_time(
    batch: &RecordBatch,
    partition: &str,
    violations: &mut Vec<QualityViolation>,
) {
    let Some(event) = timestamp_column(batch, "event_time") else {
        return;
    };
    let Some(available) = timestamp_column(batch, "available_at") else {
        return;
    };
    let receive = timestamp_column(batch, "receive_time");

    for row in 0..batch.num_rows() {
        if event.is_null(row) || available.is_null(row) {
            continue;
        }
        let event_value = event.value(row);
        let available_value = available.value(row);
        if event_value > available_value {
            violations.push(violation(
                QualitySeverity::Fatal,
                QualityCode::EventAfterAvailable,
                "event_time is later than available_at",
                partition,
                Some(row),
            ));
        }
        if let Some(receive) = receive
            && !receive.is_null(row)
        {
            let receive_value = receive.value(row);
            if receive_value < event_value {
                violations.push(violation(
                    QualitySeverity::Error,
                    QualityCode::ReceiveBeforeEvent,
                    "receive_time is earlier than event_time",
                    partition,
                    Some(row),
                ));
            }
            if available_value < receive_value {
                violations.push(violation(
                    QualitySeverity::Fatal,
                    QualityCode::AvailableBeforeReceive,
                    "available_at is earlier than receive_time",
                    partition,
                    Some(row),
                ));
            }
        }
    }

    for row in 1..batch.num_rows() {
        if !event.is_null(row - 1) && !event.is_null(row) && event.value(row) < event.value(row - 1)
        {
            violations.push(violation(
                QualitySeverity::Error,
                QualityCode::UnsortedInput,
                "event_time is not monotonic within the partition",
                partition,
                Some(row),
            ));
        }
    }
}

fn validate_bars(batch: &RecordBatch, partition: &str, violations: &mut Vec<QualityViolation>) {
    let start = required_timestamp_column(batch, "bar_start");
    let end = required_timestamp_column(batch, "bar_end");
    let event = required_timestamp_column(batch, "event_time");
    let open = required_int64_column(batch, "open_units");
    let high = required_int64_column(batch, "high_units");
    let low = required_int64_column(batch, "low_units");
    let close = required_int64_column(batch, "close_units");
    let volume = required_int64_column(batch, "volume_units");

    for row in 0..batch.num_rows() {
        if start.value(row) >= end.value(row) || event.value(row) != end.value(row) {
            violations.push(violation(
                QualitySeverity::Fatal,
                QualityCode::InvalidBarInterval,
                "bar_start must be before bar_end and event_time must equal bar_end",
                partition,
                Some(row),
            ));
        }
        if volume.value(row) < 0 {
            violations.push(violation(
                QualitySeverity::Fatal,
                QualityCode::InvalidQuantity,
                "bar volume must not be negative",
                partition,
                Some(row),
            ));
        }
        if [open, high, low, close]
            .iter()
            .all(|column| !column.is_null(row))
        {
            let high_value = high.value(row);
            let low_value = low.value(row);
            if low_value > high_value
                || high_value < open.value(row)
                || high_value < close.value(row)
                || low_value > open.value(row)
                || low_value > close.value(row)
            {
                violations.push(violation(
                    QualitySeverity::Fatal,
                    QualityCode::InvalidBarPriceRange,
                    "OHLC values violate the bar price range",
                    partition,
                    Some(row),
                ));
            }
        }
    }
}

fn validate_trades(batch: &RecordBatch, partition: &str, violations: &mut Vec<QualityViolation>) {
    let quantity = required_int64_column(batch, "quantity_units");
    for row in 0..batch.num_rows() {
        if quantity.value(row) <= 0 {
            violations.push(violation(
                QualitySeverity::Fatal,
                QualityCode::InvalidQuantity,
                "trade quantity must be greater than zero",
                partition,
                Some(row),
            ));
        }
    }
}

fn validate_quotes(batch: &RecordBatch, partition: &str, violations: &mut Vec<QualityViolation>) {
    let bid = required_int64_column(batch, "bid_price_units");
    let bid_quantity = required_int64_column(batch, "bid_quantity_units");
    let ask = required_int64_column(batch, "ask_price_units");
    let ask_quantity = required_int64_column(batch, "ask_quantity_units");
    for row in 0..batch.num_rows() {
        if bid.is_null(row) != bid_quantity.is_null(row)
            || ask.is_null(row) != ask_quantity.is_null(row)
        {
            violations.push(violation(
                QualitySeverity::Fatal,
                QualityCode::MissingQuotePair,
                "quote price and quantity must be null or present together",
                partition,
                Some(row),
            ));
        }
        if !bid.is_null(row) && !ask.is_null(row) && bid.value(row) >= ask.value(row) {
            violations.push(violation(
                QualitySeverity::Warning,
                QualityCode::CrossedOrLockedQuote,
                "bid is greater than or equal to ask",
                partition,
                Some(row),
            ));
        }
    }
}

fn timestamp_column<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> Option<&'a TimestampNanosecondArray> {
    batch
        .column_by_name(name)
        .and_then(|column| column.as_any().downcast_ref())
}

fn required_timestamp_column<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> &'a TimestampNanosecondArray {
    timestamp_column(batch, name).expect("registered schema guarantees timestamp column")
}

fn required_int64_column<'a>(batch: &'a RecordBatch, name: &str) -> &'a Int64Array {
    batch
        .column_by_name(name)
        .and_then(|column| column.as_any().downcast_ref())
        .expect("registered schema guarantees int64 column")
}

fn violation(
    severity: QualitySeverity,
    code: QualityCode,
    message: &str,
    partition: &str,
    row: Option<usize>,
) -> QualityViolation {
    QualityViolation {
        severity,
        code,
        message: message.to_owned(),
        partition: Some(partition.to_owned()),
        row: row.map(|value| u64::try_from(value).expect("usize row index fits u64")),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        ArrayRef, BooleanArray, Date32Array, Int64Array, RecordBatch, StringArray,
        TimestampNanosecondArray, UInt32Array, UInt64Array,
    };
    use arrow_schema::{DataType, TimeUnit};

    use super::*;
    use crate::descriptor_for_ref;

    #[test]
    fn event_after_available_is_fatal() {
        let descriptor = descriptor_for_ref("dataset:trades@v1").unwrap();
        let mut columns = descriptor
            .schema
            .fields()
            .iter()
            .map(|field| one_value_array(field.data_type()))
            .collect::<Vec<ArrayRef>>();
        let event_index = descriptor.schema.index_of("event_time").unwrap();
        let available_index = descriptor.schema.index_of("available_at").unwrap();
        let quantity_index = descriptor.schema.index_of("quantity_units").unwrap();
        columns[event_index] =
            Arc::new(TimestampNanosecondArray::from(vec![2]).with_timezone("UTC"));
        columns[available_index] =
            Arc::new(TimestampNanosecondArray::from(vec![1]).with_timezone("UTC"));
        columns[quantity_index] = Arc::new(Int64Array::from(vec![1]));
        let batch = RecordBatch::try_new(descriptor.schema.clone(), columns).unwrap();
        let violations = validate_record_batch(&descriptor, &batch, "test");
        assert!(violations.iter().any(|value| {
            value.code == QualityCode::EventAfterAvailable
                && value.severity == QualitySeverity::Fatal
        }));
    }

    fn one_value_array(data_type: &DataType) -> ArrayRef {
        match data_type {
            DataType::Boolean => Arc::new(BooleanArray::from(vec![false])),
            DataType::Int64 => Arc::new(Int64Array::from(vec![1])),
            DataType::UInt32 => Arc::new(UInt32Array::from(vec![1])),
            DataType::UInt64 => Arc::new(UInt64Array::from(vec![1])),
            DataType::Float64 => Arc::new(arrow_array::Float64Array::from(vec![1.0])),
            DataType::Utf8 => Arc::new(StringArray::from(vec!["value"])),
            DataType::Date32 => Arc::new(Date32Array::from(vec![1])),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                Arc::new(TimestampNanosecondArray::from(vec![1]).with_timezone("UTC"))
            }
            unsupported => panic!("test helper does not support {unsupported:?}"),
        }
    }
}
