//! Versioned schema documents, fingerprints, and compatibility checks.

use std::{collections::BTreeMap, fmt, str::FromStr};

use fh_types::{CanonicalJsonError, ContentHash, hash_canonical_json};
use semver::Version;
use serde_json::Value;
use thiserror::Error;

const SCHEMA_ID_FIELD: &str = "x-fh-schema-id";
const SCHEMA_VERSION_FIELD: &str = "x-fh-schema-version";

/// A validated, versioned Factor Harness JSON Schema document.
#[derive(Clone, Debug)]
pub struct SchemaDocument {
    id: SchemaId,
    version: SchemaVersion,
    fingerprint: ContentHash,
    document: Value,
}

impl SchemaDocument {
    /// Parses a schema and verifies the Factor Harness metadata fields.
    ///
    /// # Errors
    ///
    /// Returns an error when JSON parsing, metadata validation, or fingerprinting fails.
    pub fn parse_json(source: &str) -> Result<Self, SchemaError> {
        let document: Value = serde_json::from_str(source)?;
        Self::from_value(document)
    }

    /// Verifies schema metadata and computes a canonical fingerprint.
    ///
    /// # Errors
    ///
    /// Returns an error when required schema metadata is invalid or fingerprinting fails.
    pub fn from_value(document: Value) -> Result<Self, SchemaError> {
        let object = document.as_object().ok_or(SchemaError::RootMustBeObject)?;
        let id = object
            .get(SCHEMA_ID_FIELD)
            .and_then(Value::as_str)
            .ok_or(SchemaError::MissingMetadata(SCHEMA_ID_FIELD))?
            .parse()?;
        let version = object
            .get(SCHEMA_VERSION_FIELD)
            .and_then(Value::as_str)
            .ok_or(SchemaError::MissingMetadata(SCHEMA_VERSION_FIELD))?
            .parse()?;

        if object.get("$schema").and_then(Value::as_str).is_none() {
            return Err(SchemaError::MissingMetadata("$schema"));
        }
        if object.get("type").and_then(Value::as_str) != Some("object") {
            return Err(SchemaError::RootTypeMustBeObject);
        }

        let fingerprint = hash_canonical_json(&document)?;
        Ok(Self {
            id,
            version,
            fingerprint,
            document,
        })
    }

    /// Returns the stable schema identity.
    #[must_use]
    pub fn id(&self) -> &SchemaId {
        &self.id
    }

    /// Returns the semantic schema version.
    #[must_use]
    pub const fn version(&self) -> &SchemaVersion {
        &self.version
    }

    /// Returns the canonical schema fingerprint.
    #[must_use]
    pub const fn fingerprint(&self) -> ContentHash {
        self.fingerprint
    }

    /// Returns the parsed JSON Schema document.
    #[must_use]
    pub const fn document(&self) -> &Value {
        &self.document
    }
}

/// Stable logical schema name, such as `fh.factor-spec`.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SchemaId(String);

impl SchemaId {
    /// Returns the identity text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SchemaId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl FromStr for SchemaId {
    type Err = SchemaError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let valid = !value.is_empty()
            && value.len() <= 128
            && value.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'-')
            });
        if !valid {
            return Err(SchemaError::InvalidSchemaId(value.to_owned()));
        }
        Ok(Self(value.to_owned()))
    }
}

/// Semantic version of a schema contract.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SchemaVersion(Version);

impl SchemaVersion {
    /// Returns the semantic major version.
    #[must_use]
    pub const fn major(&self) -> u64 {
        self.0.major
    }
}

impl fmt::Display for SchemaVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl FromStr for SchemaVersion {
    type Err = SchemaError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let normalized = match value.matches('.').count() {
            0 => format!("{value}.0.0"),
            1 => format!("{value}.0"),
            _ => value.to_owned(),
        };
        Version::parse(&normalized)
            .map(Self)
            .map_err(|error| SchemaError::InvalidSchemaVersion(value.to_owned(), error))
    }
}

/// Result of checking whether a next schema can read previous documents.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Compatibility {
    /// The next schema can read data valid under the previous schema.
    BackwardReadable,
    /// A major version changed and requires an explicit migration/reader.
    MajorVersionChange,
    /// Both schemas claim the same version but have different fingerprints.
    VersionFingerprintConflict,
    /// A previously valid field was removed.
    PropertyRemoved,
    /// A previously valid field changed its JSON type.
    PropertyTypeChanged,
    /// The next schema introduced a required field absent from old documents.
    RequiredPropertyAdded,
}

/// Checks the v1 structural rules for a backward-readable schema evolution.
///
/// # Errors
///
/// Returns an error when the logical schema IDs differ or either schema lacks required
/// structural fields.
pub fn check_backward_compatibility(
    previous: &SchemaDocument,
    next: &SchemaDocument,
) -> Result<Compatibility, SchemaError> {
    if previous.id != next.id {
        return Err(SchemaError::SchemaIdMismatch {
            expected: previous.id.to_string(),
            actual: next.id.to_string(),
        });
    }
    if previous.version.major() != next.version.major() {
        return Ok(Compatibility::MajorVersionChange);
    }
    if previous.version == next.version && previous.fingerprint != next.fingerprint {
        return Ok(Compatibility::VersionFingerprintConflict);
    }

    let previous_properties = properties(previous.document())?;
    let next_properties = properties(next.document())?;
    for (name, previous_property) in previous_properties {
        let Some(next_property) = next_properties.get(name) else {
            return Ok(Compatibility::PropertyRemoved);
        };
        if json_type(previous_property) != json_type(next_property) {
            return Ok(Compatibility::PropertyTypeChanged);
        }
    }

    let previous_required = required(previous.document())?;
    let next_required = required(next.document())?;
    if next_required
        .iter()
        .any(|property| !previous_required.contains(property))
    {
        return Ok(Compatibility::RequiredPropertyAdded);
    }

    Ok(Compatibility::BackwardReadable)
}

fn properties(document: &Value) -> Result<&serde_json::Map<String, Value>, SchemaError> {
    document
        .get("properties")
        .and_then(Value::as_object)
        .ok_or(SchemaError::MissingProperties)
}

fn required(document: &Value) -> Result<Vec<&str>, SchemaError> {
    let Some(values) = document.get("required") else {
        return Ok(Vec::new());
    };
    values
        .as_array()
        .ok_or(SchemaError::InvalidRequired)?
        .iter()
        .map(|value| value.as_str().ok_or(SchemaError::InvalidRequired))
        .collect()
}

fn json_type(value: &Value) -> Option<&str> {
    value.get("type").and_then(Value::as_str)
}

/// In-memory schema registry used by local mode and contract tests.
#[derive(Debug, Default)]
pub struct SchemaRegistry {
    documents: BTreeMap<(SchemaId, SchemaVersion), SchemaDocument>,
}

impl SchemaRegistry {
    /// Registers a schema, rejecting a same-version fingerprint conflict.
    ///
    /// # Errors
    ///
    /// Returns an error when the exact schema ID and version already has another fingerprint.
    pub fn register(&mut self, document: SchemaDocument) -> Result<ContentHash, SchemaError> {
        let key = (document.id.clone(), document.version.clone());
        if let Some(existing) = self.documents.get(&key) {
            if existing.fingerprint != document.fingerprint {
                return Err(SchemaError::VersionFingerprintConflict {
                    id: document.id.to_string(),
                    version: document.version.to_string(),
                });
            }
            return Ok(existing.fingerprint);
        }
        let fingerprint = document.fingerprint;
        self.documents.insert(key, document);
        Ok(fingerprint)
    }

    /// Resolves an exact schema version.
    #[must_use]
    pub fn get(&self, id: &SchemaId, version: &SchemaVersion) -> Option<&SchemaDocument> {
        self.documents.get(&(id.clone(), version.clone()))
    }

    /// Returns the number of exact schema versions.
    #[must_use]
    pub fn len(&self) -> usize {
        self.documents.len()
    }

    /// Returns true when no schemas are registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.documents.is_empty()
    }
}

/// Schema contract or evolution error.
#[derive(Debug, Error)]
pub enum SchemaError {
    /// Input was not valid JSON.
    #[error("schema is not valid JSON: {0}")]
    InvalidJson(#[from] serde_json::Error),
    /// Canonical fingerprinting failed.
    #[error("failed to fingerprint schema: {0}")]
    Canonical(#[from] CanonicalJsonError),
    /// A schema document is always a JSON object.
    #[error("schema root must be a JSON object")]
    RootMustBeObject,
    /// The root must describe an object contract.
    #[error("schema root type must be 'object'")]
    RootTypeMustBeObject,
    /// Required Factor Harness schema metadata was absent.
    #[error("schema is missing required metadata '{0}'")]
    MissingMetadata(&'static str),
    /// The logical ID was malformed.
    #[error("invalid schema ID '{0}'")]
    InvalidSchemaId(String),
    /// The version was not valid semantic version text.
    #[error("invalid schema version '{0}': {1}")]
    InvalidSchemaVersion(String, semver::Error),
    /// Compatibility only applies to the same logical schema.
    #[error("schema ID mismatch: expected '{expected}', got '{actual}'")]
    SchemaIdMismatch {
        /// Expected logical identity.
        expected: String,
        /// Actual logical identity.
        actual: String,
    },
    /// A contract schema must expose object properties.
    #[error("schema must define object 'properties'")]
    MissingProperties,
    /// `required` must be an array of strings.
    #[error("schema 'required' must be an array of strings")]
    InvalidRequired,
    /// Same ID/version cannot refer to two different documents.
    #[error("schema '{id}' version '{version}' has conflicting fingerprints")]
    VersionFingerprintConflict {
        /// Logical schema ID.
        id: String,
        /// Conflicting semantic version.
        version: String,
    },
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn schema(version: &str, properties: &Value, required: &Value) -> SchemaDocument {
        SchemaDocument::from_value(json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "x-fh-schema-id": "fh.example",
            "x-fh-schema-version": version,
            "type": "object",
            "properties": properties,
            "required": required,
            "additionalProperties": false
        }))
        .unwrap()
    }

    #[test]
    fn metadata_and_fingerprint_are_stable() {
        let document = schema(
            "1.0",
            &json!({"name": {"type": "string"}}),
            &json!(["name"]),
        );
        assert_eq!(document.id().as_str(), "fh.example");
        assert_eq!(document.version().to_string(), "1.0.0");

        let reparsed = SchemaDocument::parse_json(&document.document().to_string()).unwrap();
        assert_eq!(document.fingerprint(), reparsed.fingerprint());
    }

    #[test]
    fn optional_property_is_backward_readable() {
        let previous = schema(
            "1.0.0",
            &json!({"name": {"type": "string"}}),
            &json!(["name"]),
        );
        let next = schema(
            "1.1.0",
            &json!({"name": {"type": "string"}, "description": {"type": "string"}}),
            &json!(["name"]),
        );
        assert_eq!(
            check_backward_compatibility(&previous, &next).unwrap(),
            Compatibility::BackwardReadable
        );
    }

    #[test]
    fn added_required_property_is_not_backward_readable() {
        let previous = schema(
            "1.0.0",
            &json!({"name": {"type": "string"}}),
            &json!(["name"]),
        );
        let next = schema(
            "1.1.0",
            &json!({"name": {"type": "string"}, "owner": {"type": "string"}}),
            &json!(["name", "owner"]),
        );
        assert_eq!(
            check_backward_compatibility(&previous, &next).unwrap(),
            Compatibility::RequiredPropertyAdded
        );
    }

    #[test]
    fn registry_rejects_same_version_with_different_bytes() {
        let first = schema(
            "1.0.0",
            &json!({"name": {"type": "string"}}),
            &json!(["name"]),
        );
        let second = schema(
            "1.0.0",
            &json!({"name": {"type": "number"}}),
            &json!(["name"]),
        );
        let mut registry = SchemaRegistry::default();
        registry.register(first).unwrap();
        assert!(matches!(
            registry.register(second),
            Err(SchemaError::VersionFingerprintConflict { .. })
        ));
    }
}
