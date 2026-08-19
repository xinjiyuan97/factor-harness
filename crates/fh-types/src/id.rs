use std::{fmt, str::FromStr};

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use thiserror::Error;
use uuid::Uuid;

const BLAKE3_PREFIX: &str = "blake3:";

/// A time-ordered identity for mutable/stateful domain objects.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ObjectId(Uuid);

impl ObjectId {
    /// Creates a new `UUIDv7` identifier.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    /// Returns the wrapped UUID.
    #[must_use]
    pub const fn as_uuid(&self) -> &Uuid {
        &self.0
    }
}

impl Default for ObjectId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for ObjectId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl FromStr for ObjectId {
    type Err = ObjectIdParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let uuid = Uuid::parse_str(value).map_err(ObjectIdParseError::InvalidUuid)?;
        if uuid.get_version_num() != 7 {
            return Err(ObjectIdParseError::NotVersionSeven);
        }
        Ok(Self(uuid))
    }
}

impl Serialize for ObjectId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for ObjectId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        value.parse().map_err(de::Error::custom)
    }
}

/// Failure while parsing an [`ObjectId`].
#[derive(Debug, Error)]
pub enum ObjectIdParseError {
    /// The input was not a UUID.
    #[error("invalid UUID: {0}")]
    InvalidUuid(uuid::Error),
    /// Factor Harness stateful IDs are always `UUIDv7`.
    #[error("object ID must be UUIDv7")]
    NotVersionSeven,
}

/// A BLAKE3 content identity for immutable documents and artifacts.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ContentHash([u8; blake3::OUT_LEN]);

impl ContentHash {
    /// Creates a content identity from a trusted raw BLAKE3 digest.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; blake3::OUT_LEN]) -> Self {
        Self(bytes)
    }

    /// Hashes the supplied bytes.
    #[must_use]
    pub fn digest(bytes: &[u8]) -> Self {
        Self(*blake3::hash(bytes).as_bytes())
    }

    /// Returns the raw 32-byte digest.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; blake3::OUT_LEN] {
        &self.0
    }
}

impl fmt::Display for ContentHash {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{BLAKE3_PREFIX}{}", hex::encode(self.0))
    }
}

impl FromStr for ContentHash {
    type Err = ContentHashParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let encoded = value
            .strip_prefix(BLAKE3_PREFIX)
            .ok_or(ContentHashParseError::MissingPrefix)?;
        let mut bytes = [0_u8; blake3::OUT_LEN];
        hex::decode_to_slice(encoded, &mut bytes).map_err(ContentHashParseError::InvalidHex)?;
        Ok(Self(bytes))
    }
}

impl Serialize for ContentHash {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for ContentHash {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        value.parse().map_err(de::Error::custom)
    }
}

/// Failure while parsing a BLAKE3 content identity.
#[derive(Debug, Error)]
pub enum ContentHashParseError {
    /// The stable algorithm prefix was absent.
    #[error("content hash must start with '{BLAKE3_PREFIX}'")]
    MissingPrefix,
    /// The digest was not exactly 32 valid bytes of hexadecimal data.
    #[error("invalid BLAKE3 hex digest: {0}")]
    InvalidHex(hex::FromHexError),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn object_id_is_uuid_v7_and_round_trips() {
        let id = ObjectId::new();
        assert_eq!(id.as_uuid().get_version_num(), 7);
        assert_eq!(id.to_string().parse::<ObjectId>().unwrap(), id);
        assert_eq!(
            serde_json::from_str::<ObjectId>(&serde_json::to_string(&id).unwrap()).unwrap(),
            id
        );
    }

    #[test]
    fn object_id_rejects_other_uuid_versions() {
        let nil = Uuid::nil().to_string();
        assert!(matches!(
            nil.parse::<ObjectId>(),
            Err(ObjectIdParseError::NotVersionSeven)
        ));
    }

    #[test]
    fn content_hash_round_trips() {
        let hash = ContentHash::digest(b"factor-harness");
        assert_eq!(hash.to_string().parse::<ContentHash>().unwrap(), hash);
        assert_eq!(hash.to_string().len(), BLAKE3_PREFIX.len() + 64);
    }

    #[test]
    fn blake3_algorithm_identity_is_frozen() {
        assert_eq!(
            ContentHash::digest(b"").to_string(),
            "blake3:af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
        );
    }
}
