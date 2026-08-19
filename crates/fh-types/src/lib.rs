//! Stable primitive contracts shared by all Factor Harness components.

mod canonical;
mod error;
mod fixed;
mod id;
mod timestamp;

pub use canonical::{
    CanonicalJsonError, canonical_json, canonical_json_bytes, hash_canonical_json,
};
pub use error::{ErrorCategory, ErrorCode, ErrorEnvelope};
pub use fixed::{FixedI64, FixedPointError};
pub use id::{ContentHash, ContentHashParseError, ObjectId, ObjectIdParseError};
pub use timestamp::{DurationNs, TimestampError, TimestampNs};
