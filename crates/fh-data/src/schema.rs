use std::{collections::HashMap, fmt, sync::Arc};

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use fh_types::{CanonicalJsonError, ContentHash, hash_canonical_json};
use serde::Serialize;
use thiserror::Error;

const PRICE_SCALE: &str = "8";
const QUANTITY_SCALE: &str = "0";
const FINGERPRINT_KEY: &str = "fh.schema_fingerprint";

/// Built-in logical datasets available during the data-foundation milestone.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum BuiltinDataset {
    InstrumentMaster,
    FundamentalsPit,
    UniverseMembership,
    CorporateActions,
    Bars1d,
    Bars1m,
    Trades,
    Quotes,
    NewsEvents,
    PolicyEvents,
    EventEntityLinks,
    EventSignals,
    EventFeatures,
}

impl BuiltinDataset {
    /// Returns the stable dataset resource reference.
    #[must_use]
    pub const fn resource_ref(self) -> &'static str {
        match self {
            Self::InstrumentMaster => "dataset:instrument_master@v1",
            Self::FundamentalsPit => "dataset:fundamentals_pit@v1",
            Self::UniverseMembership => "dataset:universe_membership@v1",
            Self::CorporateActions => "dataset:corporate_actions@v1",
            Self::Bars1d => "dataset:bars_1d@v1",
            Self::Bars1m => "dataset:bars_1m@v1",
            Self::Trades => "dataset:trades@v1",
            Self::Quotes => "dataset:quotes@v1",
            Self::NewsEvents => "dataset:news_events@v1",
            Self::PolicyEvents => "dataset:policy_events@v1",
            Self::EventEntityLinks => "dataset:event_entity_links@v1",
            Self::EventSignals => "dataset:event_signals@v1",
            Self::EventFeatures => "dataset:event_features@v1",
        }
    }

    /// Returns the CSV fixture filename when the dataset has a golden source fixture.
    #[must_use]
    pub const fn fixture_name(self) -> Option<&'static str> {
        match self {
            Self::Bars1d => Some("bars_1d.csv"),
            Self::Bars1m => Some("bars_1m.csv"),
            Self::Trades => Some("trades.csv"),
            Self::Quotes => Some("quotes.csv"),
            Self::InstrumentMaster
            | Self::FundamentalsPit
            | Self::UniverseMembership
            | Self::CorporateActions
            | Self::NewsEvents
            | Self::PolicyEvents
            | Self::EventEntityLinks
            | Self::EventSignals
            | Self::EventFeatures => None,
        }
    }
}

impl fmt::Display for BuiltinDataset {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.resource_ref().fmt(formatter)
    }
}

/// Arrow schema plus Factor Harness identity and canonical fingerprint.
#[derive(Clone, Debug)]
pub struct ArrowSchemaDescriptor {
    pub dataset: BuiltinDataset,
    pub schema_id: &'static str,
    pub schema_version: &'static str,
    pub schema: Arc<Schema>,
    pub fingerprint: ContentHash,
    pub ordering: &'static [&'static str],
}

/// Returns all built-in descriptors in stable resource-reference order.
///
/// # Errors
///
/// Returns an error if an internal Arrow data type cannot be fingerprinted.
pub fn builtin_descriptors() -> Result<Vec<ArrowSchemaDescriptor>, DataSchemaError> {
    [
        BuiltinDataset::InstrumentMaster,
        BuiltinDataset::FundamentalsPit,
        BuiltinDataset::UniverseMembership,
        BuiltinDataset::CorporateActions,
        BuiltinDataset::Bars1d,
        BuiltinDataset::Bars1m,
        BuiltinDataset::Quotes,
        BuiltinDataset::Trades,
        BuiltinDataset::NewsEvents,
        BuiltinDataset::PolicyEvents,
        BuiltinDataset::EventEntityLinks,
        BuiltinDataset::EventSignals,
        BuiltinDataset::EventFeatures,
    ]
    .into_iter()
    .map(descriptor)
    .collect()
}

/// Resolves a built-in descriptor by exact dataset resource reference.
///
/// # Errors
///
/// Returns an error for an unknown reference or a fingerprinting failure.
pub fn descriptor_for_ref(resource_ref: &str) -> Result<ArrowSchemaDescriptor, DataSchemaError> {
    let dataset = [
        BuiltinDataset::InstrumentMaster,
        BuiltinDataset::FundamentalsPit,
        BuiltinDataset::UniverseMembership,
        BuiltinDataset::CorporateActions,
        BuiltinDataset::Bars1d,
        BuiltinDataset::Bars1m,
        BuiltinDataset::Trades,
        BuiltinDataset::Quotes,
        BuiltinDataset::NewsEvents,
        BuiltinDataset::PolicyEvents,
        BuiltinDataset::EventEntityLinks,
        BuiltinDataset::EventSignals,
        BuiltinDataset::EventFeatures,
    ]
    .into_iter()
    .find(|dataset| dataset.resource_ref() == resource_ref)
    .ok_or_else(|| DataSchemaError::UnknownDataset(resource_ref.to_owned()))?;
    descriptor(dataset)
}

fn descriptor(dataset: BuiltinDataset) -> Result<ArrowSchemaDescriptor, DataSchemaError> {
    let (schema_id, fields, ordering): (&str, Vec<Field>, &[&str]) = match dataset {
        BuiltinDataset::InstrumentMaster => (
            "fh.market.instrument-master",
            instrument_master_fields(),
            &["instrument_id", "valid_from"],
        ),
        BuiltinDataset::FundamentalsPit => (
            "fh.market.fundamentals-pit",
            fundamentals_pit_fields(),
            &[
                "instrument_id",
                "field_id",
                "period_end",
                "available_at",
                "revision_seq",
            ],
        ),
        BuiltinDataset::UniverseMembership => (
            "fh.market.universe-membership",
            universe_membership_fields(),
            &["universe_id", "effective_from", "instrument_id"],
        ),
        BuiltinDataset::CorporateActions => (
            "fh.market.corporate-actions",
            corporate_action_fields(),
            &["instrument_id", "ex_date", "available_at", "revision_seq"],
        ),
        BuiltinDataset::Bars1d | BuiltinDataset::Bars1m => (
            "fh.market.bars",
            bar_fields(),
            &["event_time", "instrument_id"],
        ),
        BuiltinDataset::Trades => (
            "fh.market.trades",
            trade_fields(),
            &["event_time", "channel_id", "sequence", "source_record_id"],
        ),
        BuiltinDataset::Quotes => (
            "fh.market.quotes",
            quote_fields(),
            &["event_time", "channel_id", "sequence", "source_record_id"],
        ),
        BuiltinDataset::NewsEvents
        | BuiltinDataset::PolicyEvents
        | BuiltinDataset::EventEntityLinks
        | BuiltinDataset::EventSignals
        | BuiltinDataset::EventFeatures => information_descriptor(dataset),
    };

    let metadata = HashMap::from([
        ("fh.schema_id".to_owned(), schema_id.to_owned()),
        ("fh.schema_version".to_owned(), "1.0.0".to_owned()),
    ]);
    let schema = Schema::new_with_metadata(fields, metadata);
    let fingerprint = fingerprint_arrow_schema(&schema)?;
    let mut metadata = schema.metadata().clone();
    metadata.insert(FINGERPRINT_KEY.to_owned(), fingerprint.to_string());
    let schema = Arc::new(Schema::new_with_metadata(schema.fields().clone(), metadata));

    Ok(ArrowSchemaDescriptor {
        dataset,
        schema_id,
        schema_version: "1.0.0",
        schema,
        fingerprint,
        ordering,
    })
}

fn information_descriptor(
    dataset: BuiltinDataset,
) -> (&'static str, Vec<Field>, &'static [&'static str]) {
    match dataset {
        BuiltinDataset::NewsEvents => (
            "fh.information.news-events",
            news_event_fields(),
            &["event_time", "source_id", "event_id", "revision_seq"],
        ),
        BuiltinDataset::PolicyEvents => (
            "fh.information.policy-events",
            policy_event_fields(),
            &[
                "event_time",
                "jurisdiction",
                "authority",
                "event_id",
                "revision_seq",
            ],
        ),
        BuiltinDataset::EventEntityLinks => (
            "fh.information.event-entity-links",
            event_entity_link_fields(),
            &[
                "available_at",
                "event_domain",
                "event_id",
                "event_revision_seq",
                "entity_ref",
            ],
        ),
        BuiltinDataset::EventSignals => (
            "fh.information.event-signals",
            event_signal_fields(),
            &[
                "available_at",
                "event_domain",
                "event_id",
                "event_revision_seq",
                "signal_ref",
            ],
        ),
        BuiltinDataset::EventFeatures => (
            "fh.information.event-features",
            event_feature_fields(),
            &["event_time", "instrument_id", "feature_ref"],
        ),
        _ => unreachable!("caller only routes information datasets"),
    }
}

/// Computes the canonical fingerprint of an Arrow schema contract.
///
/// The embedded fingerprint metadata is excluded so readers can recompute it.
///
/// # Errors
///
/// Returns an error when a field uses an unsupported Arrow data type or JSON hashing fails.
pub fn fingerprint_arrow_schema(schema: &Schema) -> Result<ContentHash, DataSchemaError> {
    let metadata = schema
        .metadata()
        .iter()
        .filter(|(key, _)| key.as_str() != FINGERPRINT_KEY)
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<HashMap<_, _>>();
    let fields = schema
        .fields()
        .iter()
        .map(|field| FieldContract::try_from(field.as_ref()))
        .collect::<Result<Vec<_>, _>>()?;
    let contract = SchemaContract { metadata, fields };
    hash_canonical_json(&contract).map_err(DataSchemaError::Canonical)
}

#[derive(Serialize)]
struct SchemaContract {
    metadata: HashMap<String, String>,
    fields: Vec<FieldContract>,
}

#[derive(Serialize)]
struct FieldContract {
    name: String,
    data_type: String,
    nullable: bool,
    metadata: HashMap<String, String>,
}

impl TryFrom<&Field> for FieldContract {
    type Error = DataSchemaError;

    fn try_from(field: &Field) -> Result<Self, Self::Error> {
        Ok(Self {
            name: field.name().clone(),
            data_type: data_type_name(field.data_type())?,
            nullable: field.is_nullable(),
            metadata: field.metadata().clone(),
        })
    }
}

fn data_type_name(data_type: &DataType) -> Result<String, DataSchemaError> {
    let name = match data_type {
        DataType::Boolean => "bool".to_owned(),
        DataType::Int8 => "int8".to_owned(),
        DataType::Int16 => "int16".to_owned(),
        DataType::Int32 => "int32".to_owned(),
        DataType::Int64 => "int64".to_owned(),
        DataType::UInt8 => "uint8".to_owned(),
        DataType::UInt16 => "uint16".to_owned(),
        DataType::UInt32 => "uint32".to_owned(),
        DataType::UInt64 => "uint64".to_owned(),
        DataType::Float16 => "float16".to_owned(),
        DataType::Float32 => "float32".to_owned(),
        DataType::Float64 => "float64".to_owned(),
        DataType::Utf8 => "utf8".to_owned(),
        DataType::Date32 => "date32".to_owned(),
        DataType::Timestamp(TimeUnit::Nanosecond, timezone) => {
            format!("timestamp_ns:{}", timezone.as_deref().unwrap_or(""))
        }
        DataType::Decimal128(precision, scale) => format!("decimal128:{precision}:{scale}"),
        unsupported => {
            return Err(DataSchemaError::UnsupportedDataType(format!(
                "{unsupported:?}"
            )));
        }
    };
    Ok(name)
}

fn instrument_master_fields() -> Vec<Field> {
    vec![
        Field::new("instrument_id", DataType::UInt64, false),
        Field::new("venue", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        timestamp_field("valid_from", false),
        timestamp_field("valid_to", true),
        Field::new("instrument_type", DataType::Utf8, false),
        Field::new("currency", DataType::Utf8, false),
        Field::new("listing_date", DataType::Date32, true),
        Field::new("delisting_date", DataType::Date32, true),
        Field::new("price_scale", DataType::UInt8, false),
        Field::new("quantity_scale", DataType::UInt8, false),
        fixed_field("lot_size_units", false, QUANTITY_SCALE, "quantity"),
        Field::new("tick_table_ref", DataType::Utf8, false),
        timestamp_field("available_at", false),
    ]
}

fn fundamentals_pit_fields() -> Vec<Field> {
    vec![
        Field::new("instrument_id", DataType::UInt64, false),
        Field::new("field_id", DataType::Utf8, false),
        Field::new("period_start", DataType::Date32, true),
        Field::new("period_end", DataType::Date32, false),
        Field::new("fiscal_period", DataType::Utf8, false),
        timestamp_field("announced_at", false),
        timestamp_field("available_at", false),
        Field::new("revision_seq", DataType::UInt32, false),
        decimal_field("value_decimal", true, 38, 12, "declared_by_unit"),
        Field::new("value_text", DataType::Utf8, true),
        Field::new("currency", DataType::Utf8, true),
        Field::new("unit", DataType::Utf8, false),
        Field::new("source_id", DataType::Utf8, false),
        quality_flags_field(),
    ]
}

fn universe_membership_fields() -> Vec<Field> {
    vec![
        Field::new("universe_id", DataType::Utf8, false),
        Field::new("instrument_id", DataType::UInt64, false),
        timestamp_field("effective_from", false),
        timestamp_field("effective_to", true),
        timestamp_field("available_at", false),
        Field::new("membership_reason", DataType::Utf8, false),
        decimal_field("weight", true, 38, 12, "dimensionless"),
        quality_flags_field(),
    ]
}

fn corporate_action_fields() -> Vec<Field> {
    vec![
        Field::new("instrument_id", DataType::UInt64, false),
        Field::new("action_type", DataType::Utf8, false),
        Field::new("ex_date", DataType::Date32, false),
        Field::new("record_date", DataType::Date32, true),
        Field::new("pay_date", DataType::Date32, true),
        timestamp_field("announced_at", false),
        timestamp_field("available_at", false),
        decimal_field("cash_amount", true, 38, 12, "currency"),
        decimal_field("ratio", true, 38, 12, "dimensionless"),
        Field::new("currency", DataType::Utf8, true),
        Field::new("revision_seq", DataType::UInt32, false),
        Field::new("source_id", DataType::Utf8, false),
        quality_flags_field(),
    ]
}

fn bar_fields() -> Vec<Field> {
    vec![
        Field::new("instrument_id", DataType::UInt64, false),
        Field::new("venue", DataType::Utf8, false),
        Field::new("trading_date", DataType::Date32, false),
        timestamp_field("event_time", false),
        timestamp_field("bar_start", false),
        timestamp_field("bar_end", false),
        timestamp_field("available_at", false),
        Field::new("interval_ns", DataType::Int64, false),
        Field::new("bar_kind", DataType::Utf8, false),
        fixed_field("open_units", true, PRICE_SCALE, "price"),
        fixed_field("high_units", true, PRICE_SCALE, "price"),
        fixed_field("low_units", true, PRICE_SCALE, "price"),
        fixed_field("close_units", true, PRICE_SCALE, "price"),
        fixed_field("volume_units", false, QUANTITY_SCALE, "quantity"),
        decimal_field("turnover", true, 38, 8, "currency"),
        Field::new("trade_count", DataType::UInt64, false),
        fixed_field("vwap_units", true, PRICE_SCALE, "price"),
        quality_flags_field(),
    ]
}

fn common_event_fields() -> Vec<Field> {
    vec![
        timestamp_field("event_time", false),
        timestamp_field("receive_time", true),
        timestamp_field("available_at", false),
        Field::new("trading_date", DataType::Date32, false),
        Field::new("venue", DataType::Utf8, false),
        Field::new("instrument_id", DataType::UInt64, false),
        Field::new("channel_id", DataType::UInt32, true),
        Field::new("sequence", DataType::UInt64, true),
        Field::new("source_id", DataType::Utf8, false),
        Field::new("source_record_id", DataType::Utf8, true),
        quality_flags_field(),
    ]
}

fn trade_fields() -> Vec<Field> {
    let mut fields = common_event_fields();
    fields.extend([
        Field::new("trade_id", DataType::Utf8, true),
        fixed_field("price_units", false, PRICE_SCALE, "price"),
        fixed_field("quantity_units", false, QUANTITY_SCALE, "quantity"),
        Field::new("aggressor_side", DataType::Utf8, true),
        Field::new("trade_type", DataType::Utf8, false),
        Field::new("is_cancelled", DataType::Boolean, false),
    ]);
    fields
}

fn quote_fields() -> Vec<Field> {
    let mut fields = common_event_fields();
    fields.extend([
        fixed_field("bid_price_units", true, PRICE_SCALE, "price"),
        fixed_field("bid_quantity_units", true, QUANTITY_SCALE, "quantity"),
        fixed_field("ask_price_units", true, PRICE_SCALE, "price"),
        fixed_field("ask_quantity_units", true, QUANTITY_SCALE, "quantity"),
        Field::new("quote_condition", DataType::Utf8, false),
    ]);
    fields
}

fn news_event_fields() -> Vec<Field> {
    vec![
        Field::new("event_id", DataType::Utf8, false),
        Field::new("revision_seq", DataType::UInt32, false),
        Field::new("source_id", DataType::Utf8, false),
        Field::new("source_record_id", DataType::Utf8, false),
        timestamp_field("event_time", false),
        timestamp_field("receive_time", false),
        timestamp_field("available_at", false),
        Field::new("status", DataType::Utf8, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("language", DataType::Utf8, false),
        Field::new("jurisdiction", DataType::Utf8, true),
        Field::new("headline", DataType::Utf8, true),
        Field::new("content_hash", DataType::Utf8, false),
        Field::new("dedup_cluster_id", DataType::Utf8, false),
        quality_flags_field(),
    ]
}

fn policy_event_fields() -> Vec<Field> {
    vec![
        Field::new("event_id", DataType::Utf8, false),
        Field::new("revision_seq", DataType::UInt32, false),
        Field::new("source_id", DataType::Utf8, false),
        Field::new("source_record_id", DataType::Utf8, false),
        timestamp_field("event_time", false),
        timestamp_field("receive_time", false),
        timestamp_field("available_at", false),
        timestamp_field("effective_from", true),
        timestamp_field("effective_to", true),
        Field::new("status", DataType::Utf8, false),
        Field::new("policy_type", DataType::Utf8, false),
        Field::new("jurisdiction", DataType::Utf8, false),
        Field::new("authority", DataType::Utf8, false),
        Field::new("language", DataType::Utf8, false),
        Field::new("title", DataType::Utf8, true),
        Field::new("content_hash", DataType::Utf8, false),
        Field::new("dedup_cluster_id", DataType::Utf8, false),
        quality_flags_field(),
    ]
}

fn event_entity_link_fields() -> Vec<Field> {
    vec![
        Field::new("event_domain", DataType::Utf8, false),
        Field::new("event_id", DataType::Utf8, false),
        Field::new("event_revision_seq", DataType::UInt32, false),
        Field::new("instrument_id", DataType::UInt64, true),
        Field::new("entity_ref", DataType::Utf8, false),
        Field::new("relation", DataType::Utf8, false),
        Field::new("confidence_ppm", DataType::UInt32, false),
        timestamp_field("available_at", false),
        Field::new("linker_ref", DataType::Utf8, false),
        Field::new("linker_hash", DataType::Utf8, false),
        quality_flags_field(),
    ]
}

fn event_signal_fields() -> Vec<Field> {
    vec![
        Field::new("event_domain", DataType::Utf8, false),
        Field::new("event_id", DataType::Utf8, false),
        Field::new("event_revision_seq", DataType::UInt32, false),
        Field::new("signal_ref", DataType::Utf8, false),
        Field::new("value_f64", DataType::Float64, false),
        timestamp_field("available_at", false),
        Field::new("extractor_ref", DataType::Utf8, false),
        Field::new("extractor_hash", DataType::Utf8, false),
        Field::new("input_content_hash", DataType::Utf8, false),
        quality_flags_field(),
    ]
}

fn event_feature_fields() -> Vec<Field> {
    vec![
        Field::new("feature_ref", DataType::Utf8, false),
        Field::new("feature_plan_hash", DataType::Utf8, false),
        Field::new("instrument_id", DataType::UInt64, false),
        timestamp_field("event_time", false),
        timestamp_field("available_at", false),
        Field::new("value_f64", DataType::Float64, true),
        Field::new("event_count", DataType::UInt64, false),
        timestamp_field("source_max_available_at", true),
        Field::new("is_valid", DataType::Boolean, false),
        quality_flags_field(),
    ]
}

fn timestamp_field(name: &str, nullable: bool) -> Field {
    Field::new(
        name,
        DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        nullable,
    )
    .with_metadata(HashMap::from([(
        "fh.logical_type".to_owned(),
        "timestamp_ns_utc".to_owned(),
    )]))
}

fn fixed_field(name: &str, nullable: bool, scale: &str, unit: &str) -> Field {
    Field::new(name, DataType::Int64, nullable).with_metadata(HashMap::from([
        ("fh.logical_type".to_owned(), "fixed_i64".to_owned()),
        ("fh.fixed_scale".to_owned(), scale.to_owned()),
        ("fh.unit".to_owned(), unit.to_owned()),
    ]))
}

fn decimal_field(name: &str, nullable: bool, precision: u8, scale: i8, unit: &str) -> Field {
    Field::new(name, DataType::Decimal128(precision, scale), nullable).with_metadata(HashMap::from(
        [
            ("fh.logical_type".to_owned(), "decimal128".to_owned()),
            ("fh.unit".to_owned(), unit.to_owned()),
        ],
    ))
}

fn quality_flags_field() -> Field {
    Field::new("quality_flags", DataType::UInt32, false).with_metadata(HashMap::from([(
        "fh.logical_type".to_owned(),
        "quality_flags@1".to_owned(),
    )]))
}

/// Arrow market schema definition error.
#[derive(Debug, Error)]
pub enum DataSchemaError {
    #[error("unknown built-in dataset '{0}'")]
    UnknownDataset(String),
    #[error("unsupported Arrow data type '{0}'")]
    UnsupportedDataType(String),
    #[error("failed to canonicalize Arrow schema: {0}")]
    Canonical(#[from] CanonicalJsonError),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn descriptors_have_stable_identity_and_embedded_fingerprint() {
        for descriptor in builtin_descriptors().unwrap() {
            assert_eq!(
                descriptor.schema.metadata().get(FINGERPRINT_KEY),
                Some(&descriptor.fingerprint.to_string())
            );
            assert_eq!(
                fingerprint_arrow_schema(&descriptor.schema).unwrap(),
                descriptor.fingerprint
            );
        }
    }

    #[test]
    fn bar_intervals_share_one_logical_schema() {
        let daily = descriptor_for_ref("dataset:bars_1d@v1").unwrap();
        let minute = descriptor_for_ref("dataset:bars_1m@v1").unwrap();
        assert_eq!(daily.schema_id, minute.schema_id);
        assert_eq!(daily.fingerprint, minute.fingerprint);
    }

    #[test]
    fn exact_types_keep_market_facts_out_of_float_columns() {
        for resource_ref in [
            "dataset:bars_1d@v1",
            "dataset:trades@v1",
            "dataset:quotes@v1",
        ] {
            let descriptor = descriptor_for_ref(resource_ref).unwrap();
            assert!(descriptor.schema.fields().iter().all(|field| {
                !matches!(
                    field.data_type(),
                    DataType::Float16 | DataType::Float32 | DataType::Float64
                )
            }));
        }
    }
}
