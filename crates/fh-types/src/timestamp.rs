use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use thiserror::Error;
use time::{OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339};

/// Nanoseconds since the Unix epoch, serialized as an RFC 3339 UTC timestamp.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct TimestampNs(i64);

impl TimestampNs {
    /// Creates a timestamp from Unix epoch nanoseconds.
    #[must_use]
    pub const fn from_unix_nanos(value: i64) -> Self {
        Self(value)
    }

    /// Returns Unix epoch nanoseconds.
    #[must_use]
    pub const fn unix_nanos(self) -> i64 {
        self.0
    }

    /// Parses a UTC RFC 3339 timestamp.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid syntax, non-UTC offsets, or values outside the
    /// supported nanosecond range.
    pub fn parse(value: &str) -> Result<Self, TimestampError> {
        let parsed = OffsetDateTime::parse(value, &Rfc3339)
            .map_err(|error| TimestampError::InvalidFormat(error.to_string()))?;
        if parsed.offset() != UtcOffset::UTC {
            return Err(TimestampError::NonUtc);
        }
        let nanos = parsed.unix_timestamp_nanos();
        let nanos = i64::try_from(nanos).map_err(|_| TimestampError::OutOfRange)?;
        Ok(Self(nanos))
    }

    fn formatted(self) -> Result<String, TimestampError> {
        let value = OffsetDateTime::from_unix_timestamp_nanos(i128::from(self.0))
            .map_err(|_| TimestampError::OutOfRange)?;
        value
            .format(&Rfc3339)
            .map_err(|error| TimestampError::InvalidFormat(error.to_string()))
    }
}

impl fmt::Display for TimestampNs {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.formatted().map_err(|_| fmt::Error)?.fmt(formatter)
    }
}

impl Serialize for TimestampNs {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.formatted().map_err(serde::ser::Error::custom)?)
    }
}

impl<'de> Deserialize<'de> for TimestampNs {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).map_err(de::Error::custom)
    }
}

/// A signed duration represented exactly in nanoseconds.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DurationNs(i64);

impl DurationNs {
    /// Creates a duration from nanoseconds.
    #[must_use]
    pub const fn new(value: i64) -> Self {
        Self(value)
    }

    /// Returns the duration in nanoseconds.
    #[must_use]
    pub const fn value(self) -> i64 {
        self.0
    }
}

/// Failure while parsing or formatting a market timestamp.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum TimestampError {
    /// The timestamp text was not valid RFC 3339.
    #[error("invalid RFC 3339 timestamp: {0}")]
    InvalidFormat(String),
    /// Public timestamps must use the UTC `Z` offset.
    #[error("timestamp must use UTC (Z) offset")]
    NonUtc,
    /// The nanosecond value does not fit the Factor Harness i64 range.
    #[error("timestamp is outside the supported nanosecond range")]
    OutOfRange,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_round_trips_with_nanosecond_precision() {
        let input = "2026-08-14T12:34:56.123456789Z";
        let timestamp = TimestampNs::parse(input).unwrap();
        assert_eq!(timestamp.to_string(), input);
        assert_eq!(
            serde_json::from_str::<TimestampNs>(&serde_json::to_string(&timestamp).unwrap())
                .unwrap(),
            timestamp
        );
    }

    #[test]
    fn timestamp_rejects_non_utc_offsets() {
        assert_eq!(
            TimestampNs::parse("2026-08-14T20:34:56+08:00").unwrap_err(),
            TimestampError::NonUtc
        );
    }
}
