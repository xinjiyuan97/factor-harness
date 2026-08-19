use fh_replay::ReplayEmission;
use fh_types::{CanonicalJsonError, ContentHash, TimestampNs, hash_canonical_json};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Exact fee fraction applied to execution notional.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeeSchedule {
    /// Maker fee numerator. A negative value represents a rebate.
    pub maker_numerator: i64,
    /// Taker fee numerator. A negative value represents a rebate.
    pub taker_numerator: i64,
    /// Shared strictly-positive denominator.
    pub denominator: u64,
    /// Conservative minimum fee per fill; rebates do not receive a minimum.
    pub minimum_fee_units: i64,
}

/// M6 fill semantics. Queue-position models are intentionally deferred to M7.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FillModel {
    TouchConservative,
}

/// Immutable simulation contract owned by policy, never by an Agent request.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SimulationPolicy {
    pub schema_version: String,
    pub replay_configuration_hash: ContentHash,
    pub order_entry_latency_ns: i64,
    pub cancel_latency_ns: i64,
    pub minimum_resting_ns: i64,
    pub stale_quote_ns: i64,
    pub fee_schedule: FeeSchedule,
    pub fill_model: FillModel,
    /// Per-event displayed/traded liquidity participation in basis points, `1..=10_000`.
    pub max_participation_bps: u16,
    pub allow_partial_fills: bool,
    pub cancel_at_session_end: bool,
    pub lot_size_units: i64,
    pub adverse_selection_horizon_ns: i64,
    /// Fixed denominator used for turnover metrics.
    pub capital_base_notional_units: i128,
}

impl SimulationPolicy {
    /// Validates immutable execution semantics.
    ///
    /// # Errors
    ///
    /// Returns an error for unsupported versions, negative latencies, invalid fee fractions,
    /// participation, lot size, horizon, or capital base.
    pub fn validate(&self) -> Result<(), SimulationError> {
        if self.schema_version != "1.0" {
            return Err(SimulationError::UnsupportedVersion(
                self.schema_version.clone(),
            ));
        }
        if self.order_entry_latency_ns < 0
            || self.cancel_latency_ns < 0
            || self.minimum_resting_ns < 0
            || self.stale_quote_ns < 0
            || self.adverse_selection_horizon_ns < 0
        {
            return Err(SimulationError::InvalidLatency);
        }
        if self.fee_schedule.denominator == 0 || self.fee_schedule.minimum_fee_units < 0 {
            return Err(SimulationError::InvalidFeeSchedule);
        }
        if !(1..=10_000).contains(&self.max_participation_bps) {
            return Err(SimulationError::InvalidParticipation);
        }
        if self.lot_size_units <= 0 || self.capital_base_notional_units <= 0 {
            return Err(SimulationError::InvalidCapacityConfiguration);
        }
        Ok(())
    }

    /// Computes deterministic policy identity.
    ///
    /// # Errors
    ///
    /// Returns an error if canonical serialization fails.
    pub fn content_hash(&self) -> Result<ContentHash, SimulationError> {
        self.validate()?;
        Ok(hash_canonical_json(self)?)
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderSide {
    Buy,
    Sell,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum OrderType {
    Market,
    Limit { price_units: i64 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeInForce {
    Day,
    ImmediateOrCancel,
}

/// Rust-planned order. Agent tools may only reference the plan that produces these rows.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderRequest {
    pub client_order_id: String,
    pub instrument_id: u64,
    pub decision_time: TimestampNs,
    pub side: OrderSide,
    pub order_type: OrderType,
    pub quantity_units: i64,
    pub time_in_force: TimeInForce,
}

/// Rust-planned cancel intent subject to configured cancel latency.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CancelRequest {
    pub client_order_id: String,
    pub decision_time: TimestampNs,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FillLiquidity {
    Maker,
    Taker,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SimulatedFill {
    pub client_order_id: String,
    pub instrument_id: u64,
    pub side: OrderSide,
    pub event_hash: ContentHash,
    pub event_time: TimestampNs,
    pub price_units: i64,
    pub quantity_units: i64,
    pub notional_units: i128,
    pub liquidity: FillLiquidity,
    pub fee_units: i128,
    pub decision_mid_units: f64,
    pub slippage_units: f64,
    pub adverse_selection_return: Option<f64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    Filled,
    PartiallyFilled,
    Cancelled,
    Expired,
    Rejected,
    Unfilled,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OrderResult {
    pub client_order_id: String,
    pub instrument_id: u64,
    pub status: OrderStatus,
    pub requested_quantity_units: i64,
    pub filled_quantity_units: i64,
    pub remaining_quantity_units: i64,
    pub active_at: TimestampNs,
    pub terminal_at: TimestampNs,
    pub rejection_reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SimulationMetrics {
    pub submitted_orders: u64,
    pub filled_orders: u64,
    pub submitted_quantity_units: i128,
    pub filled_quantity_units: i128,
    pub gross_notional_units: i128,
    pub total_fee_units: i128,
    pub fill_ratio: f64,
    pub turnover: f64,
    pub fee_rate: Option<f64>,
    pub mean_slippage_bps: Option<f64>,
    pub adverse_selection_bps: Option<f64>,
    pub capacity_notional_units: i128,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SimulationDiagnosticCode {
    OrderRejected,
    PartialFill,
    Cancelled,
    SessionEndCancelled,
    IocExpired,
    NoExecutableQuote,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SimulationDiagnostic {
    pub code: SimulationDiagnosticCode,
    pub client_order_id: String,
    pub detail: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SimulationResult {
    pub schema_version: String,
    pub simulation_policy_hash: ContentHash,
    pub replay_configuration_hash: ContentHash,
    pub orders: Vec<OrderResult>,
    pub fills: Vec<SimulatedFill>,
    pub metrics: SimulationMetrics,
    pub diagnostics: Vec<SimulationDiagnostic>,
}

/// Simulation policy, input, ordering, or exact-arithmetic failure.
#[derive(Debug, Error)]
pub enum SimulationError {
    #[error("unsupported SimulationPolicy version '{0}'")]
    UnsupportedVersion(String),
    #[error("simulation latency and horizon values must be non-negative")]
    InvalidLatency,
    #[error("fee schedule denominator/minimum is invalid")]
    InvalidFeeSchedule,
    #[error("max_participation_bps must be in 1..=10000")]
    InvalidParticipation,
    #[error("lot size and capital base must be positive")]
    InvalidCapacityConfiguration,
    #[error("SimulationPolicy is bound to a different Replay configuration")]
    ReplayConfigurationMismatch,
    #[error("replay emissions are not in strict canonical order")]
    NonCanonicalReplay,
    #[error("duplicate or invalid client order id '{0}'")]
    InvalidOrderId(String),
    #[error("order '{0}' has invalid instrument, quantity, lot, price, or time")]
    InvalidOrder(String),
    #[error("cancel references unknown order '{0}'")]
    UnknownCancelOrder(String),
    #[error("multiple cancels target order '{0}'")]
    DuplicateCancel(String),
    #[error("simulation timestamp overflow")]
    TimestampOverflow,
    #[error("simulation exact arithmetic overflow")]
    ArithmeticOverflow,
    #[error("canonical simulation hashing failed: {0}")]
    Canonical(#[from] CanonicalJsonError),
}

pub(crate) fn valid_order_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b':' | b'.'))
}

pub(crate) fn emission_mid(emission: &ReplayEmission) -> Option<f64> {
    emission.features.mid_units
}
