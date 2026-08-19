use serde::Serialize;
use serde_json::Value;
use thiserror::Error;

use crate::ContentHash;

const MAX_SAFE_JSON_INTEGER: f64 = 9_007_199_254_740_991.0;

/// Serializes a value with the Factor Harness canonical JSON v1 rules.
///
/// # Errors
///
/// Returns an error when the value cannot be represented as valid canonical JSON.
pub fn canonical_json<T>(value: &T) -> Result<String, CanonicalJsonError>
where
    T: Serialize,
{
    let bytes = canonical_json_bytes(value)?;
    String::from_utf8(bytes).map_err(CanonicalJsonError::InvalidUtf8)
}

/// Serializes a value to deterministic UTF-8 JSON bytes.
///
/// # Errors
///
/// Returns an error when the value cannot be represented as valid canonical JSON.
pub fn canonical_json_bytes<T>(value: &T) -> Result<Vec<u8>, CanonicalJsonError>
where
    T: Serialize,
{
    let value = serde_json::to_value(value)?;
    let mut output = Vec::new();
    write_value(&value, &mut output)?;
    Ok(output)
}

/// Hashes a value after canonical JSON serialization.
///
/// # Errors
///
/// Returns an error when canonical JSON serialization fails.
pub fn hash_canonical_json<T>(value: &T) -> Result<ContentHash, CanonicalJsonError>
where
    T: Serialize,
{
    Ok(ContentHash::digest(&canonical_json_bytes(value)?))
}

fn write_value(value: &Value, output: &mut Vec<u8>) -> Result<(), CanonicalJsonError> {
    match value {
        Value::Null => output.extend_from_slice(b"null"),
        Value::Bool(value) => output.extend_from_slice(if *value { b"true" } else { b"false" }),
        Value::Number(value) => output.extend_from_slice(canonical_number(value)?.as_bytes()),
        Value::String(value) => serde_json::to_writer(output, value)?,
        Value::Array(values) => {
            output.push(b'[');
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    output.push(b',');
                }
                write_value(value, output)?;
            }
            output.push(b']');
        }
        Value::Object(values) => {
            output.push(b'{');
            let mut entries = values.iter().collect::<Vec<_>>();
            entries.sort_unstable_by(|(left, _), (right, _)| left.as_bytes().cmp(right.as_bytes()));
            for (index, (key, value)) in entries.into_iter().enumerate() {
                if index > 0 {
                    output.push(b',');
                }
                serde_json::to_writer(&mut *output, key)?;
                output.push(b':');
                write_value(value, output)?;
            }
            output.push(b'}');
        }
    }
    Ok(())
}

fn canonical_number(number: &serde_json::Number) -> Result<String, CanonicalJsonError> {
    if let Some(value) = number.as_i64() {
        return Ok(value.to_string());
    }
    if let Some(value) = number.as_u64() {
        return Ok(value.to_string());
    }

    let value = number
        .as_f64()
        .ok_or_else(|| CanonicalJsonError::InvalidNumber(number.to_string()))?;
    if !value.is_finite() {
        return Err(CanonicalJsonError::InvalidNumber(number.to_string()));
    }
    if value == 0.0 {
        return Ok("0".to_owned());
    }
    if value.fract() == 0.0 && value.abs() <= MAX_SAFE_JSON_INTEGER {
        return Ok(format!("{value:.0}"));
    }
    Ok(number.to_string())
}

/// Failure to create canonical JSON.
#[derive(Debug, Error)]
pub enum CanonicalJsonError {
    /// Serialization into JSON failed.
    #[error("failed to serialize JSON: {0}")]
    Json(#[from] serde_json::Error),
    /// A non-JSON numeric value was encountered.
    #[error("invalid JSON number: {0}")]
    InvalidNumber(String),
    /// Canonical output must always be valid UTF-8.
    #[error("canonical JSON was not valid UTF-8: {0}")]
    InvalidUtf8(#[source] std::string::FromUtf8Error),
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn object_keys_are_sorted_recursively() {
        let value = json!({"z": 1, "a": {"y": 2, "b": 3}});
        assert_eq!(
            canonical_json(&value).unwrap(),
            r#"{"a":{"b":3,"y":2},"z":1}"#
        );
    }

    #[test]
    fn semantically_equal_numbers_are_normalized() {
        let integer: Value = serde_json::from_str(r#"{"n":1}"#).unwrap();
        let float: Value = serde_json::from_str(r#"{"n":1.0}"#).unwrap();
        assert_eq!(
            canonical_json(&integer).unwrap(),
            canonical_json(&float).unwrap()
        );
        assert_eq!(
            hash_canonical_json(&integer).unwrap(),
            hash_canonical_json(&float).unwrap()
        );
    }

    #[test]
    fn negative_zero_is_normalized() {
        let value: Value = serde_json::from_str("-0.0").unwrap();
        assert_eq!(canonical_json(&value).unwrap(), "0");
    }
}
