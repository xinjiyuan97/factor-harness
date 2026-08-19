use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::ObjectId;

/// Stable high-level error categories exposed across all interfaces.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCategory {
    /// Request or contract validation failed.
    Validation,
    /// The caller lacks a required capability.
    Authorization,
    /// A research or execution budget was exhausted.
    Budget,
    /// The request conflicts with existing immutable state.
    Conflict,
    /// The referenced object was not found.
    NotFound,
    /// Input data violated its quality policy.
    DataQuality,
    /// A deterministic execution job failed.
    Execution,
    /// Artifact or metadata persistence failed.
    Storage,
    /// An invariant or unexpected internal dependency failed.
    Internal,
}

/// Stable machine-readable error codes introduced by the contract milestone.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    /// A typed request or domain invariant was invalid.
    ValidationFailed,
    /// JSON or Arrow input did not conform to its declared schema.
    SchemaValidationFailed,
    /// Canonical content could not be parsed or hashed.
    CanonicalizationFailed,
    /// A stateful identifier was invalid.
    InvalidObjectId,
    /// A content hash was invalid or did not match bytes.
    InvalidContentHash,
    /// A schema major version is not supported.
    UnsupportedSchemaMajor,
    /// An idempotency key was reused for a different request.
    ConflictIdempotencyKey,
    /// A factor input would not be available at decision time.
    FactorTemporalLeakage,
    /// A caller requested a capability outside its run scope.
    CapabilityDenied,
    /// A governed resource limit was exhausted.
    BudgetExceeded,
    /// A request conflicted with immutable state or an invalid lifecycle transition.
    StateConflict,
    /// A requested persistent object was not found.
    ObjectNotFound,
    /// A sealed input failed quality or byte-integrity checks.
    DataQualityRejected,
    /// A deterministic compiler, executor, evaluator, replay, or simulation operation failed.
    ExecutionFailed,
    /// Metadata or artifact persistence failed.
    StorageFailed,
    /// An internal invariant failed.
    InternalInvariantViolation,
}

/// Transport-neutral error response shared by Python, CLI, and remote APIs.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ErrorEnvelope {
    /// Stable machine-readable code.
    pub code: ErrorCode,
    /// Stable broad category.
    pub category: ErrorCategory,
    /// Safe human-readable message.
    pub message: String,
    /// Whether retrying the same semantic request may succeed.
    pub retryable: bool,
    /// Correlation ID for logs and traces.
    pub trace_id: ObjectId,
    /// Structured, permission-filtered diagnostic context.
    #[serde(default)]
    pub details: Value,
}

impl ErrorEnvelope {
    /// Creates an error envelope with empty details and a new trace ID.
    #[must_use]
    pub fn new(
        code: ErrorCode,
        category: ErrorCategory,
        message: impl Into<String>,
        retryable: bool,
    ) -> Self {
        Self {
            code,
            category,
            message: message.into(),
            retryable,
            trace_id: ObjectId::new(),
            details: Value::Object(serde_json::Map::new()),
        }
    }

    /// Adds structured diagnostics after they have been permission filtered.
    #[must_use]
    pub fn with_details(mut self, details: Value) -> Self {
        self.details = details;
        self
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn envelope_has_stable_wire_names() {
        let envelope = ErrorEnvelope::new(
            ErrorCode::FactorTemporalLeakage,
            ErrorCategory::Validation,
            "input is not available",
            false,
        )
        .with_details(json!({"node_id": "n7"}));
        let value = serde_json::to_value(envelope).unwrap();
        assert_eq!(value["code"], "FACTOR_TEMPORAL_LEAKAGE");
        assert_eq!(value["category"], "validation");
        assert_eq!(value["details"]["node_id"], "n7");
    }
}
