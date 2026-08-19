//! Deterministic Trade/Quote/L1 event replay with resumable state.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use fh_ir::LateDataPolicy;
use fh_types::{
    CanonicalJsonError, ContentHash, TimestampNs, canonical_json_bytes, hash_canonical_json,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const QUALITY_OUTSIDE_SESSION: u32 = 1 << 0;
pub const QUALITY_INVALID_PRICE: u32 = 1 << 1;
pub const QUALITY_SEQUENCE_GAP: u32 = 1 << 2;
pub const QUALITY_STALE_QUOTE: u32 = 1 << 3;
pub const QUALITY_LATE_EVENT: u32 = 1 << 4;
pub const QUALITY_DUPLICATE: u32 = 1 << 5;
pub const QUALITY_HALTED: u32 = 1 << 6;
pub const QUALITY_AUCTION: u32 = 1 << 7;
pub const QUALITY_CROSSED_LOCKED: u32 = 1 << 8;

/// Aggressor side normalized by the market-data adapter.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AggressorSide {
    Unknown,
    Buy,
    Sell,
}

/// Supported L1 trade classifications.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TradeType {
    Regular,
    Auction,
    Cross,
    Correction,
}

/// Supported L1 quote conditions.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuoteCondition {
    Normal,
    Halted,
    Indicative,
    Auction,
}

/// Exact trade payload. Prices and quantities remain integer storage units.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TradeEvent {
    pub trade_id: Option<String>,
    pub price_units: i64,
    pub quantity_units: i64,
    pub aggressor_side: AggressorSide,
    pub trade_type: TradeType,
    pub is_cancelled: bool,
}

/// Complete top-of-book snapshot carried by one quote event.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuoteEvent {
    pub bid_price_units: Option<i64>,
    pub bid_quantity_units: Option<i64>,
    pub ask_price_units: Option<i64>,
    pub ask_quantity_units: Option<i64>,
    pub quote_condition: QuoteCondition,
}

/// Replay payload supported by the M6 L1 engine.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "payload", rename_all = "snake_case")]
pub enum MarketEvent {
    Trade(TradeEvent),
    Quote(QuoteEvent),
}

/// One normalized market event with exchange, receive, and decision-availability clocks.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplayEvent {
    pub event_time: TimestampNs,
    pub receive_time: Option<TimestampNs>,
    pub available_at: TimestampNs,
    pub trading_date: i32,
    pub venue: String,
    pub instrument_id: u64,
    pub channel_id: Option<u32>,
    pub sequence: Option<u64>,
    pub source_id: String,
    pub source_record_id: Option<String>,
    pub quality_flags: u32,
    pub event: MarketEvent,
}

impl ReplayEvent {
    fn validate(&self) -> Result<(), ReplayError> {
        if self.venue.is_empty()
            || self.source_id.is_empty()
            || self.instrument_id == 0
            || self.available_at < self.event_time
            || self
                .receive_time
                .is_some_and(|receive| receive < self.event_time)
            || self
                .receive_time
                .is_some_and(|receive| self.available_at < receive)
        {
            return Err(ReplayError::InvalidEvent);
        }
        match &self.event {
            MarketEvent::Trade(trade) => {
                if trade.price_units <= 0 || trade.quantity_units <= 0 {
                    return Err(ReplayError::InvalidEvent);
                }
            }
            MarketEvent::Quote(quote) => validate_quote_pairs(quote)?,
        }
        Ok(())
    }

    fn key(&self) -> Result<ReplayKey, ReplayError> {
        Ok(ReplayKey {
            event_time: self.event_time,
            channel_id: self.channel_id.unwrap_or(u32::MAX),
            sequence: self.sequence.unwrap_or(u64::MAX),
            source_record_id: self.source_record_id.clone().unwrap_or_default(),
            event_kind: match self.event {
                MarketEvent::Quote(_) => 0,
                MarketEvent::Trade(_) => 1,
            },
            event_hash: hash_canonical_json(self)?,
        })
    }
}

/// Canonical total ordering key. Content hash removes arrival-order tie breaking.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct ReplayKey {
    pub event_time: TimestampNs,
    pub channel_id: u32,
    pub sequence: u64,
    pub source_record_id: String,
    pub event_kind: u8,
    pub event_hash: ContentHash,
}

/// Venue session phase relevant to L1 replay.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionPhase {
    Auction,
    Continuous,
    Break,
    Closed,
}

/// One half-open venue session interval.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplaySession {
    pub venue: String,
    pub trading_date: i32,
    pub session_id: u32,
    pub phase: SessionPhase,
    pub start: TimestampNs,
    pub end: TimestampNs,
    pub orders_allowed: bool,
    pub trades_expected: bool,
}

/// Duplicate source-record behavior.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DuplicatePolicy {
    Reject,
    Ignore,
}

/// Sequence-gap behavior for full L1 snapshots.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GapPolicy {
    Reject,
    FlagAndRecoverOnQuote,
    ContinueFlagged,
}

/// Outside-session behavior.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutsideSessionPolicy {
    Reject,
    Flag,
}

/// Supported rolling clocks.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum WindowSpec {
    EventCount { count: u64 },
    Time { duration_ns: i64 },
    Volume { quantity_units: i64 },
    Dollar { notional_units: i128 },
}

/// Immutable replay semantics.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplayPolicy {
    pub schema_version: String,
    pub late_data_policy: LateDataPolicy,
    pub watermark_ns: Option<i64>,
    pub duplicate_policy: DuplicatePolicy,
    pub gap_policy: GapPolicy,
    pub outside_session_policy: OutsideSessionPolicy,
    pub feed_latency_ns: i64,
    pub decision_latency_ns: i64,
    pub stale_quote_ns: i64,
    pub reset_on_session: bool,
    pub windows: BTreeMap<String, WindowSpec>,
}

impl ReplayPolicy {
    /// Validates bounded latency, watermark, and window semantics.
    ///
    /// # Errors
    ///
    /// Returns an error for unsupported versions, inconsistent watermark configuration, negative
    /// latency/staleness, invalid names, or zero/negative windows.
    pub fn validate(&self) -> Result<(), ReplayError> {
        if self.schema_version != "1.0" {
            return Err(ReplayError::UnsupportedVersion(self.schema_version.clone()));
        }
        match (self.late_data_policy, self.watermark_ns) {
            (LateDataPolicy::ReorderWithinWatermark, Some(value)) if value > 0 => {}
            (LateDataPolicy::Reject | LateDataPolicy::Ignore, None) => {}
            _ => return Err(ReplayError::InvalidWatermark),
        }
        if self.feed_latency_ns < 0 || self.decision_latency_ns < 0 || self.stale_quote_ns < 0 {
            return Err(ReplayError::InvalidLatency);
        }
        for (name, window) in &self.windows {
            if !valid_name(name)
                || match window {
                    WindowSpec::EventCount { count } => *count == 0,
                    WindowSpec::Time { duration_ns } => *duration_ns <= 0,
                    WindowSpec::Volume { quantity_units } => *quantity_units <= 0,
                    WindowSpec::Dollar { notional_units } => *notional_units <= 0,
                }
            {
                return Err(ReplayError::InvalidWindow(name.clone()));
            }
        }
        Ok(())
    }
}

/// Current valid L1 snapshot.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct L1State {
    pub event_time: TimestampNs,
    pub available_at: TimestampNs,
    pub bid_price_units: i64,
    pub bid_quantity_units: i64,
    pub ask_price_units: i64,
    pub ask_quantity_units: i64,
    pub valid: bool,
    pub halted: bool,
}

/// Current exact trade aggregates and L1 state for one instrument.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct InstrumentState {
    pub quote: Option<L1State>,
    pub last_trade_price_units: Option<i64>,
    pub trade_count: u64,
    pub cumulative_volume_units: i128,
    pub cumulative_notional_units: i128,
    pub cumulative_signed_volume_units: i128,
    pub sequence_valid: bool,
}

impl Default for InstrumentState {
    fn default() -> Self {
        Self {
            quote: None,
            last_trade_price_units: None,
            trade_count: 0,
            cumulative_volume_units: 0,
            cumulative_notional_units: 0,
            cumulative_signed_volume_units: 0,
            sequence_valid: true,
        }
    }
}

/// Hand-checkable L1/microstructure features after one event.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MicrostructureFeatures {
    pub mid_units: Option<f64>,
    pub spread_units: Option<i64>,
    pub microprice_units: Option<f64>,
    pub book_imbalance: Option<f64>,
    pub order_flow_imbalance_units: Option<i128>,
    pub signed_trade_volume_units: Option<i64>,
}

/// Rolling trade-window facts for one named clock.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WindowStats {
    pub complete: bool,
    pub trade_count: u64,
    pub volume_units: i128,
    pub notional_units: i128,
    pub signed_volume_units: i128,
    pub vwap_units: Option<f64>,
    pub price_return: Option<f64>,
}

/// One deterministic replay emission.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReplayEmission {
    pub replay_key: ReplayKey,
    pub event_hash: ContentHash,
    pub event_time: TimestampNs,
    pub available_at: TimestampNs,
    pub trading_date: i32,
    pub venue: String,
    pub session_id: Option<u32>,
    pub instrument_id: u64,
    pub quality_flags: u32,
    pub state: InstrumentState,
    pub features: MicrostructureFeatures,
    pub windows: BTreeMap<String, WindowStats>,
}

/// Structured replay diagnostic retained beside outputs.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReplayDiagnostic {
    pub code: ReplayDiagnosticCode,
    pub event_hash: ContentHash,
    pub instrument_id: u64,
    pub detail: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayDiagnosticCode {
    LateIgnored,
    DuplicateIgnored,
    SequenceGap,
    OutsideSession,
    CrossedOrLocked,
    StaleQuote,
    SessionReset,
}

/// Outputs produced by one ingest/finish operation.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ReplayStep {
    pub emissions: Vec<ReplayEmission>,
    pub diagnostics: Vec<ReplayDiagnostic>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct TradeSample {
    event_time: TimestampNs,
    price_units: i64,
    quantity_units: i64,
    signed_quantity_units: i64,
    notional_units: i128,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
struct WindowState {
    samples: VecDeque<TradeSample>,
    volume_units: i128,
    notional_units: i128,
    signed_volume_units: i128,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
struct InstrumentRuntime {
    state: InstrumentState,
    windows: BTreeMap<String, WindowState>,
    session: Option<(i32, u32)>,
}

/// Self-hashed durable replay cursor and operator state.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReplayCheckpoint {
    pub schema_version: String,
    pub configuration_hash: ContentHash,
    pub max_event_time: Option<TimestampNs>,
    pub last_emitted: Option<ReplayKey>,
    pub pending: Vec<ReplayEvent>,
    instrument_states: BTreeMap<u64, InstrumentRuntime>,
    channel_sequences: BTreeMap<u32, u64>,
    seen_source_records: BTreeSet<(String, String)>,
    pub processed_events: u64,
    pub ignored_events: u64,
    pub checkpoint_hash: ContentHash,
}

impl ReplayCheckpoint {
    /// Recomputes and verifies checkpoint identity.
    ///
    /// # Errors
    ///
    /// Returns an error for canonical serialization failure or mutation.
    pub fn verify_hash(&self) -> Result<(), ReplayError> {
        let actual = checkpoint_hash(self)?;
        if actual != self.checkpoint_hash {
            return Err(ReplayError::CheckpointHashMismatch {
                expected: self.checkpoint_hash,
                actual,
            });
        }
        Ok(())
    }
}

/// Stateful, deterministic L1 event replay engine.
#[derive(Clone, Debug)]
pub struct ReplayEngine {
    policy: ReplayPolicy,
    sessions: Vec<ReplaySession>,
    configuration_hash: ContentHash,
    max_event_time: Option<TimestampNs>,
    last_emitted: Option<ReplayKey>,
    pending: BTreeMap<ReplayKey, ReplayEvent>,
    instrument_states: BTreeMap<u64, InstrumentRuntime>,
    channel_sequences: BTreeMap<u32, u64>,
    seen_source_records: BTreeSet<(String, String)>,
    processed_events: u64,
    ignored_events: u64,
}

impl ReplayEngine {
    /// Creates a new engine from immutable replay/session policy.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid policy, sessions, or canonical configuration identity.
    pub fn new(
        policy: ReplayPolicy,
        mut sessions: Vec<ReplaySession>,
    ) -> Result<Self, ReplayError> {
        policy.validate()?;
        validate_sessions(&mut sessions)?;
        let configuration_hash = hash_canonical_json(&serde_json::json!({
            "policy": policy,
            "sessions": sessions,
        }))?;
        Ok(Self {
            policy,
            sessions,
            configuration_hash,
            max_event_time: None,
            last_emitted: None,
            pending: BTreeMap::new(),
            instrument_states: BTreeMap::new(),
            channel_sequences: BTreeMap::new(),
            seen_source_records: BTreeSet::new(),
            processed_events: 0,
            ignored_events: 0,
        })
    }

    /// Restores a verified checkpoint under the exact same immutable configuration.
    ///
    /// # Errors
    ///
    /// Returns an error for checkpoint mutation, configuration mismatch, or duplicate pending keys.
    pub fn restore(
        policy: ReplayPolicy,
        sessions: Vec<ReplaySession>,
        checkpoint: &ReplayCheckpoint,
    ) -> Result<Self, ReplayError> {
        checkpoint.verify_hash()?;
        let mut engine = Self::new(policy, sessions)?;
        if engine.configuration_hash != checkpoint.configuration_hash {
            return Err(ReplayError::CheckpointConfigurationMismatch);
        }
        engine.max_event_time = checkpoint.max_event_time;
        engine.last_emitted.clone_from(&checkpoint.last_emitted);
        engine.instrument_states = checkpoint.instrument_states.clone();
        engine.channel_sequences = checkpoint.channel_sequences.clone();
        engine
            .seen_source_records
            .clone_from(&checkpoint.seen_source_records);
        engine.processed_events = checkpoint.processed_events;
        engine.ignored_events = checkpoint.ignored_events;
        for event in &checkpoint.pending {
            let key = event.key()?;
            if engine.pending.insert(key, event.clone()).is_some() {
                return Err(ReplayError::DuplicateCanonicalKey);
            }
        }
        Ok(engine)
    }

    /// Ingests one arrival and emits all events made safe by the selected late-data policy.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid/duplicate/too-late input or policy/state arithmetic failure.
    pub fn ingest(&mut self, event: ReplayEvent) -> Result<ReplayStep, ReplayError> {
        let original = self.clone();
        let result = self.ingest_inner(event);
        if result.is_err() {
            *self = original;
        }
        result
    }

    fn ingest_inner(&mut self, event: ReplayEvent) -> Result<ReplayStep, ReplayError> {
        event.validate()?;
        let key = event.key()?;
        if self.is_duplicate_source(&event) {
            return self.handle_duplicate(&event, key.event_hash);
        }
        match self.policy.late_data_policy {
            LateDataPolicy::Reject | LateDataPolicy::Ignore => {
                if self.last_emitted.as_ref().is_some_and(|last| key <= *last) {
                    return self.handle_late(&event, key.event_hash);
                }
                self.process(key, &event)
            }
            LateDataPolicy::ReorderWithinWatermark => {
                if self.last_emitted.as_ref().is_some_and(|last| key <= *last) {
                    return Err(ReplayError::LateBeyondWatermark);
                }
                self.max_event_time = Some(
                    self.max_event_time
                        .map_or(event.event_time, |current| current.max(event.event_time)),
                );
                if self.pending.insert(key, event).is_some() {
                    return Err(ReplayError::DuplicateCanonicalKey);
                }
                let watermark = self
                    .max_event_time
                    .ok_or(ReplayError::InvalidEvent)?
                    .unix_nanos()
                    .checked_sub(self.policy.watermark_ns.unwrap_or_default())
                    .map(TimestampNs::from_unix_nanos)
                    .ok_or(ReplayError::TimestampOverflow)?;
                self.flush_through(watermark)
            }
        }
    }

    /// Flushes every buffered event at end-of-stream.
    ///
    /// # Errors
    ///
    /// Returns an error if a buffered event violates replay state invariants.
    pub fn finish(&mut self) -> Result<ReplayStep, ReplayError> {
        let original = self.clone();
        let result = self.finish_inner();
        if result.is_err() {
            *self = original;
        }
        result
    }

    fn finish_inner(&mut self) -> Result<ReplayStep, ReplayError> {
        let keys = self.pending.keys().cloned().collect::<Vec<_>>();
        let mut output = ReplayStep::default();
        for key in keys {
            let event = self.pending.remove(&key).ok_or(ReplayError::InvalidEvent)?;
            output.extend(self.process(key, &event)?);
        }
        Ok(output)
    }

    /// Creates a self-hashed checkpoint including buffered reorder events and all operator state.
    ///
    /// # Errors
    ///
    /// Returns an error only if canonical serialization fails.
    pub fn checkpoint(&self) -> Result<ReplayCheckpoint, ReplayError> {
        let mut checkpoint = ReplayCheckpoint {
            schema_version: "1.0".to_owned(),
            configuration_hash: self.configuration_hash,
            max_event_time: self.max_event_time,
            last_emitted: self.last_emitted.clone(),
            pending: self.pending.values().cloned().collect(),
            instrument_states: self.instrument_states.clone(),
            channel_sequences: self.channel_sequences.clone(),
            seen_source_records: self.seen_source_records.clone(),
            processed_events: self.processed_events,
            ignored_events: self.ignored_events,
            checkpoint_hash: ContentHash::digest(b"staged-replay-checkpoint"),
        };
        checkpoint.checkpoint_hash = checkpoint_hash(&checkpoint)?;
        Ok(checkpoint)
    }

    pub const fn processed_events(&self) -> u64 {
        self.processed_events
    }

    pub const fn ignored_events(&self) -> u64 {
        self.ignored_events
    }

    fn flush_through(&mut self, watermark: TimestampNs) -> Result<ReplayStep, ReplayError> {
        let keys = self
            .pending
            .keys()
            .take_while(|key| key.event_time <= watermark)
            .cloned()
            .collect::<Vec<_>>();
        let mut output = ReplayStep::default();
        for key in keys {
            let event = self.pending.remove(&key).ok_or(ReplayError::InvalidEvent)?;
            output.extend(self.process(key, &event)?);
        }
        Ok(output)
    }

    #[allow(clippy::too_many_lines)]
    fn process(&mut self, key: ReplayKey, event: &ReplayEvent) -> Result<ReplayStep, ReplayError> {
        if self.last_emitted.as_ref().is_some_and(|last| key <= *last) {
            return Err(ReplayError::NonMonotonicEmission);
        }
        let event_hash = key.event_hash;
        let mut step = ReplayStep::default();
        let mut flags = event.quality_flags;
        let session = self.session(event).cloned();
        if session.is_none() {
            if self.policy.outside_session_policy == OutsideSessionPolicy::Reject {
                return Err(ReplayError::OutsideSession);
            }
            flags |= QUALITY_OUTSIDE_SESSION;
            step.diagnostics.push(diagnostic(
                ReplayDiagnosticCode::OutsideSession,
                event,
                event_hash,
                "event is outside every configured half-open session",
            ));
        }
        if let Some(session) = &session {
            if matches!(session.phase, SessionPhase::Auction) {
                flags |= QUALITY_AUCTION;
            }
            let runtime = self
                .instrument_states
                .entry(event.instrument_id)
                .or_default();
            let session_key = (session.trading_date, session.session_id);
            if runtime
                .session
                .is_some_and(|current| current != session_key)
                && self.policy.reset_on_session
            {
                runtime.state = InstrumentState::default();
                runtime.windows.clear();
                step.diagnostics.push(diagnostic(
                    ReplayDiagnosticCode::SessionReset,
                    event,
                    event_hash,
                    "instrument state reset at session boundary",
                ));
            }
            runtime.session = Some(session_key);
        }
        if let (Some(channel), Some(sequence)) = (event.channel_id, event.sequence) {
            if let Some(previous) = self.channel_sequences.get(&channel).copied()
                && sequence != previous.saturating_add(1)
            {
                if self.policy.gap_policy == GapPolicy::Reject {
                    return Err(ReplayError::SequenceGap {
                        channel,
                        expected: previous.saturating_add(1),
                        actual: sequence,
                    });
                }
                flags |= QUALITY_SEQUENCE_GAP;
                step.diagnostics.push(diagnostic(
                    ReplayDiagnosticCode::SequenceGap,
                    event,
                    event_hash,
                    &format!(
                        "channel {channel} expected {}, received {sequence}",
                        previous.saturating_add(1)
                    ),
                ));
                self.instrument_states
                    .entry(event.instrument_id)
                    .or_default()
                    .state
                    .sequence_valid = false;
            }
            self.channel_sequences.insert(channel, sequence);
        }
        let available_at = decision_available_at(&self.policy, event)?;
        let runtime = self
            .instrument_states
            .entry(event.instrument_id)
            .or_default();
        let previous_quote = runtime.state.quote.clone();
        let mut signed_trade_volume = None;
        let mut order_flow_imbalance = None;
        match &event.event {
            MarketEvent::Quote(quote) => {
                let crossed = quote
                    .bid_price_units
                    .zip(quote.ask_price_units)
                    .is_some_and(|(bid, ask)| bid >= ask);
                if crossed {
                    flags |= QUALITY_CROSSED_LOCKED;
                    step.diagnostics.push(diagnostic(
                        ReplayDiagnosticCode::CrossedOrLocked,
                        event,
                        event_hash,
                        "normal L1 quote is crossed or locked",
                    ));
                }
                if quote.quote_condition == QuoteCondition::Halted {
                    flags |= QUALITY_HALTED;
                }
                order_flow_imbalance = previous_quote
                    .as_ref()
                    .and_then(|previous| quote_ofi(previous, quote));
                runtime.state.quote =
                    complete_quote(quote).map(|(bid, bid_qty, ask, ask_qty)| L1State {
                        event_time: event.event_time,
                        available_at,
                        bid_price_units: bid,
                        bid_quantity_units: bid_qty,
                        ask_price_units: ask,
                        ask_quantity_units: ask_qty,
                        valid: !crossed
                            && quote.quote_condition == QuoteCondition::Normal
                            && runtime.state.sequence_valid,
                        halted: quote.quote_condition == QuoteCondition::Halted,
                    });
                if self.policy.gap_policy == GapPolicy::FlagAndRecoverOnQuote {
                    runtime.state.sequence_valid = true;
                    if let Some(book) = runtime.state.quote.as_mut() {
                        book.valid = !crossed && quote.quote_condition == QuoteCondition::Normal;
                    }
                }
            }
            MarketEvent::Trade(trade) => {
                if trade.trade_type == TradeType::Auction {
                    flags |= QUALITY_AUCTION;
                }
                if !trade.is_cancelled
                    && matches!(trade.trade_type, TradeType::Regular | TradeType::Auction)
                {
                    let signed = match trade.aggressor_side {
                        AggressorSide::Buy => trade.quantity_units,
                        AggressorSide::Sell => -trade.quantity_units,
                        AggressorSide::Unknown => 0,
                    };
                    signed_trade_volume = Some(signed);
                    apply_trade(runtime, &self.policy.windows, event, trade, signed)?;
                }
                if runtime.state.quote.as_ref().is_some_and(|quote| {
                    event
                        .event_time
                        .unix_nanos()
                        .saturating_sub(quote.event_time.unix_nanos())
                        > self.policy.stale_quote_ns
                }) {
                    flags |= QUALITY_STALE_QUOTE;
                    step.diagnostics.push(diagnostic(
                        ReplayDiagnosticCode::StaleQuote,
                        event,
                        event_hash,
                        "last L1 quote exceeds stale_quote_ns",
                    ));
                }
            }
        }
        let features = features(&runtime.state, order_flow_imbalance, signed_trade_volume);
        let windows = window_stats(runtime, &self.policy.windows);
        step.emissions.push(ReplayEmission {
            replay_key: key.clone(),
            event_hash,
            event_time: event.event_time,
            available_at,
            trading_date: event.trading_date,
            venue: event.venue.clone(),
            session_id: session.as_ref().map(|value| value.session_id),
            instrument_id: event.instrument_id,
            quality_flags: flags,
            state: runtime.state.clone(),
            features,
            windows,
        });
        self.last_emitted = Some(key);
        self.processed_events = self
            .processed_events
            .checked_add(1)
            .ok_or(ReplayError::CounterOverflow)?;
        Ok(step)
    }

    fn session(&self, event: &ReplayEvent) -> Option<&ReplaySession> {
        self.sessions.iter().find(|session| {
            session.venue == event.venue
                && session.trading_date == event.trading_date
                && event.event_time >= session.start
                && event.event_time < session.end
        })
    }

    fn is_duplicate_source(&mut self, event: &ReplayEvent) -> bool {
        event.source_record_id.as_ref().is_some_and(|record| {
            !self
                .seen_source_records
                .insert((event.source_id.clone(), record.clone()))
        })
    }

    fn handle_duplicate(
        &mut self,
        event: &ReplayEvent,
        event_hash: ContentHash,
    ) -> Result<ReplayStep, ReplayError> {
        if self.policy.duplicate_policy == DuplicatePolicy::Reject {
            return Err(ReplayError::DuplicateSourceRecord);
        }
        self.ignored_events = self
            .ignored_events
            .checked_add(1)
            .ok_or(ReplayError::CounterOverflow)?;
        Ok(ReplayStep {
            emissions: Vec::new(),
            diagnostics: vec![diagnostic(
                ReplayDiagnosticCode::DuplicateIgnored,
                event,
                event_hash,
                "duplicate source record ignored",
            )],
        })
    }

    fn handle_late(
        &mut self,
        event: &ReplayEvent,
        event_hash: ContentHash,
    ) -> Result<ReplayStep, ReplayError> {
        if self.policy.late_data_policy == LateDataPolicy::Reject {
            return Err(ReplayError::LateEvent);
        }
        self.ignored_events = self
            .ignored_events
            .checked_add(1)
            .ok_or(ReplayError::CounterOverflow)?;
        Ok(ReplayStep {
            emissions: Vec::new(),
            diagnostics: vec![diagnostic(
                ReplayDiagnosticCode::LateIgnored,
                event,
                event_hash,
                "late event ignored by policy",
            )],
        })
    }
}

impl ReplayStep {
    fn extend(&mut self, other: Self) {
        self.emissions.extend(other.emissions);
        self.diagnostics.extend(other.diagnostics);
    }
}

fn validate_quote_pairs(quote: &QuoteEvent) -> Result<(), ReplayError> {
    let bid_pair = quote.bid_price_units.is_some() == quote.bid_quantity_units.is_some();
    let ask_pair = quote.ask_price_units.is_some() == quote.ask_quantity_units.is_some();
    let positive = quote
        .bid_price_units
        .into_iter()
        .chain(quote.ask_price_units)
        .all(|value| value > 0)
        && quote
            .bid_quantity_units
            .into_iter()
            .chain(quote.ask_quantity_units)
            .all(|value| value > 0);
    if !bid_pair || !ask_pair || !positive {
        return Err(ReplayError::InvalidEvent);
    }
    Ok(())
}

fn complete_quote(quote: &QuoteEvent) -> Option<(i64, i64, i64, i64)> {
    Some((
        quote.bid_price_units?,
        quote.bid_quantity_units?,
        quote.ask_price_units?,
        quote.ask_quantity_units?,
    ))
}

fn decision_available_at(
    policy: &ReplayPolicy,
    event: &ReplayEvent,
) -> Result<TimestampNs, ReplayError> {
    let feed_ready = event
        .receive_time
        .unwrap_or(event.available_at)
        .unix_nanos()
        .checked_add(policy.feed_latency_ns)
        .map(TimestampNs::from_unix_nanos)
        .ok_or(ReplayError::TimestampOverflow)?;
    event
        .available_at
        .max(feed_ready)
        .unix_nanos()
        .checked_add(policy.decision_latency_ns)
        .map(TimestampNs::from_unix_nanos)
        .ok_or(ReplayError::TimestampOverflow)
}

fn quote_ofi(previous: &L1State, quote: &QuoteEvent) -> Option<i128> {
    let (bid, bid_qty, ask, ask_qty) = complete_quote(quote)?;
    let mut value = 0_i128;
    if bid >= previous.bid_price_units {
        value += i128::from(bid_qty);
    }
    if bid <= previous.bid_price_units {
        value -= i128::from(previous.bid_quantity_units);
    }
    if ask <= previous.ask_price_units {
        value -= i128::from(ask_qty);
    }
    if ask >= previous.ask_price_units {
        value += i128::from(previous.ask_quantity_units);
    }
    Some(value)
}

fn apply_trade(
    runtime: &mut InstrumentRuntime,
    specs: &BTreeMap<String, WindowSpec>,
    event: &ReplayEvent,
    trade: &TradeEvent,
    signed: i64,
) -> Result<(), ReplayError> {
    let notional = i128::from(trade.price_units)
        .checked_mul(i128::from(trade.quantity_units))
        .ok_or(ReplayError::ArithmeticOverflow)?;
    runtime.state.last_trade_price_units = Some(trade.price_units);
    runtime.state.trade_count = runtime
        .state
        .trade_count
        .checked_add(1)
        .ok_or(ReplayError::CounterOverflow)?;
    runtime.state.cumulative_volume_units = runtime
        .state
        .cumulative_volume_units
        .checked_add(i128::from(trade.quantity_units))
        .ok_or(ReplayError::ArithmeticOverflow)?;
    runtime.state.cumulative_notional_units = runtime
        .state
        .cumulative_notional_units
        .checked_add(notional)
        .ok_or(ReplayError::ArithmeticOverflow)?;
    runtime.state.cumulative_signed_volume_units = runtime
        .state
        .cumulative_signed_volume_units
        .checked_add(i128::from(signed))
        .ok_or(ReplayError::ArithmeticOverflow)?;
    for (name, spec) in specs {
        let state = runtime.windows.entry(name.clone()).or_default();
        state.push(
            TradeSample {
                event_time: event.event_time,
                price_units: trade.price_units,
                quantity_units: trade.quantity_units,
                signed_quantity_units: signed,
                notional_units: notional,
            },
            spec,
        )?;
    }
    Ok(())
}

impl WindowState {
    fn push(&mut self, sample: TradeSample, spec: &WindowSpec) -> Result<(), ReplayError> {
        self.volume_units = self
            .volume_units
            .checked_add(i128::from(sample.quantity_units))
            .ok_or(ReplayError::ArithmeticOverflow)?;
        self.notional_units = self
            .notional_units
            .checked_add(sample.notional_units)
            .ok_or(ReplayError::ArithmeticOverflow)?;
        self.signed_volume_units = self
            .signed_volume_units
            .checked_add(i128::from(sample.signed_quantity_units))
            .ok_or(ReplayError::ArithmeticOverflow)?;
        self.samples.push_back(sample);
        loop {
            let remove = match (spec, self.samples.front(), self.samples.back()) {
                (WindowSpec::EventCount { count }, Some(_), _) => {
                    u64::try_from(self.samples.len()).unwrap_or(u64::MAX) > *count
                }
                (WindowSpec::Time { duration_ns }, Some(front), Some(back)) => {
                    back.event_time
                        .unix_nanos()
                        .saturating_sub(front.event_time.unix_nanos())
                        > *duration_ns
                }
                (WindowSpec::Volume { quantity_units }, Some(front), _) => {
                    self.volume_units - i128::from(front.quantity_units)
                        >= i128::from(*quantity_units)
                }
                (WindowSpec::Dollar { notional_units }, Some(front), _) => {
                    self.notional_units - front.notional_units >= *notional_units
                }
                _ => false,
            };
            if !remove {
                break;
            }
            let removed = self
                .samples
                .pop_front()
                .ok_or(ReplayError::InvalidWindowState)?;
            self.volume_units -= i128::from(removed.quantity_units);
            self.notional_units -= removed.notional_units;
            self.signed_volume_units -= i128::from(removed.signed_quantity_units);
        }
        Ok(())
    }

    fn stats(&self, spec: &WindowSpec) -> WindowStats {
        let complete = match spec {
            WindowSpec::EventCount { count } => {
                u64::try_from(self.samples.len()).unwrap_or(u64::MAX) >= *count
            }
            WindowSpec::Time { duration_ns } => self
                .samples
                .front()
                .zip(self.samples.back())
                .is_some_and(|(front, back)| {
                    back.event_time
                        .unix_nanos()
                        .saturating_sub(front.event_time.unix_nanos())
                        >= *duration_ns
                }),
            WindowSpec::Volume { quantity_units } => {
                self.volume_units >= i128::from(*quantity_units)
            }
            WindowSpec::Dollar { notional_units } => self.notional_units >= *notional_units,
        };
        let vwap =
            (self.volume_units > 0).then(|| ratio_i128(self.notional_units, self.volume_units));
        let price_return =
            self.samples
                .front()
                .zip(self.samples.back())
                .and_then(|(first, last)| {
                    (first.price_units > 0).then(|| {
                        ratio_i128(
                            i128::from(last.price_units - first.price_units),
                            i128::from(first.price_units),
                        )
                    })
                });
        WindowStats {
            complete,
            trade_count: u64::try_from(self.samples.len()).unwrap_or(u64::MAX),
            volume_units: self.volume_units,
            notional_units: self.notional_units,
            signed_volume_units: self.signed_volume_units,
            vwap_units: vwap,
            price_return,
        }
    }
}

fn window_stats(
    runtime: &InstrumentRuntime,
    specs: &BTreeMap<String, WindowSpec>,
) -> BTreeMap<String, WindowStats> {
    specs
        .iter()
        .map(|(name, spec)| {
            (
                name.clone(),
                runtime.windows.get(name).map_or_else(
                    || WindowState::default().stats(spec),
                    |window| window.stats(spec),
                ),
            )
        })
        .collect()
}

fn features(
    state: &InstrumentState,
    order_flow_imbalance_units: Option<i128>,
    signed_trade_volume_units: Option<i64>,
) -> MicrostructureFeatures {
    let valid = state.quote.as_ref().filter(|quote| quote.valid);
    let mid = valid.map(|quote| {
        ratio_i128(
            i128::from(quote.bid_price_units) + i128::from(quote.ask_price_units),
            2,
        )
    });
    let spread = valid.map(|quote| quote.ask_price_units - quote.bid_price_units);
    let imbalance = valid.map(|quote| {
        ratio_i128(
            i128::from(quote.bid_quantity_units - quote.ask_quantity_units),
            i128::from(quote.bid_quantity_units) + i128::from(quote.ask_quantity_units),
        )
    });
    let microprice = valid.map(|quote| {
        ratio_i128(
            i128::from(quote.ask_price_units) * i128::from(quote.bid_quantity_units)
                + i128::from(quote.bid_price_units) * i128::from(quote.ask_quantity_units),
            i128::from(quote.bid_quantity_units) + i128::from(quote.ask_quantity_units),
        )
    });
    MicrostructureFeatures {
        mid_units: mid,
        spread_units: spread,
        microprice_units: microprice,
        book_imbalance: imbalance,
        order_flow_imbalance_units,
        signed_trade_volume_units,
    }
}

#[allow(clippy::cast_precision_loss)]
fn ratio_i128(numerator: i128, denominator: i128) -> f64 {
    numerator as f64 / denominator as f64
}

fn diagnostic(
    code: ReplayDiagnosticCode,
    event: &ReplayEvent,
    event_hash: ContentHash,
    detail: &str,
) -> ReplayDiagnostic {
    ReplayDiagnostic {
        code,
        event_hash,
        instrument_id: event.instrument_id,
        detail: detail.to_owned(),
    }
}

fn validate_sessions(sessions: &mut [ReplaySession]) -> Result<(), ReplayError> {
    sessions.sort_by(|left, right| {
        (&left.venue, left.trading_date, left.start, left.session_id).cmp(&(
            &right.venue,
            right.trading_date,
            right.start,
            right.session_id,
        ))
    });
    for session in sessions.iter() {
        if session.venue.is_empty() || session.start >= session.end {
            return Err(ReplayError::InvalidSession);
        }
    }
    if sessions.windows(2).any(|pair| {
        pair[0].venue == pair[1].venue
            && pair[0].trading_date == pair[1].trading_date
            && pair[1].start < pair[0].end
    }) {
        return Err(ReplayError::OverlappingSessions);
    }
    Ok(())
}

fn valid_name(value: &str) -> bool {
    let mut bytes = value.bytes();
    bytes.next().is_some_and(|first| first.is_ascii_lowercase())
        && bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

fn checkpoint_hash(checkpoint: &ReplayCheckpoint) -> Result<ContentHash, ReplayError> {
    let mut staged = checkpoint.clone();
    staged.checkpoint_hash = ContentHash::digest(b"staged-replay-checkpoint");
    Ok(ContentHash::digest(&canonical_json_bytes(&staged)?))
}

/// Replay contract, ordering, state, or arithmetic failure.
#[derive(Debug, Error)]
pub enum ReplayError {
    #[error("unsupported ReplayPolicy version '{0}'")]
    UnsupportedVersion(String),
    #[error("reorder watermark is inconsistent with late_data_policy")]
    InvalidWatermark,
    #[error("replay latency and staleness durations must be non-negative")]
    InvalidLatency,
    #[error("invalid replay window '{0}'")]
    InvalidWindow(String),
    #[error("invalid normalized market event")]
    InvalidEvent,
    #[error("invalid or empty replay session")]
    InvalidSession,
    #[error("replay sessions overlap")]
    OverlappingSessions,
    #[error("event is outside configured sessions")]
    OutsideSession,
    #[error("late event rejected by policy")]
    LateEvent,
    #[error("event arrived behind the already emitted watermark")]
    LateBeyondWatermark,
    #[error("duplicate source record rejected by policy")]
    DuplicateSourceRecord,
    #[error("two pending events have the same canonical key")]
    DuplicateCanonicalKey,
    #[error("attempted to emit a non-monotonic canonical key")]
    NonMonotonicEmission,
    #[error("channel {channel} sequence gap: expected {expected}, got {actual}")]
    SequenceGap {
        channel: u32,
        expected: u64,
        actual: u64,
    },
    #[error("replay timestamp arithmetic overflow")]
    TimestampOverflow,
    #[error("replay exact arithmetic overflow")]
    ArithmeticOverflow,
    #[error("replay counter overflow")]
    CounterOverflow,
    #[error("replay rolling-window state is corrupt")]
    InvalidWindowState,
    #[error("replay checkpoint does not match policy/session configuration")]
    CheckpointConfigurationMismatch,
    #[error("replay checkpoint hash mismatch: expected {expected}, got {actual}")]
    CheckpointHashMismatch {
        expected: ContentHash,
        actual: ContentHash,
    },
    #[error("canonical replay hashing failed: {0}")]
    Canonical(#[from] CanonicalJsonError),
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: i64 = 1_700_000_000_000_000_000;

    fn ts(offset: i64) -> TimestampNs {
        TimestampNs::from_unix_nanos(BASE + offset)
    }

    fn session() -> ReplaySession {
        ReplaySession {
            venue: "XTEST".to_owned(),
            trading_date: 20_000,
            session_id: 1,
            phase: SessionPhase::Continuous,
            start: ts(0),
            end: ts(1_000),
            orders_allowed: true,
            trades_expected: true,
        }
    }

    fn policy(late_data_policy: LateDataPolicy) -> ReplayPolicy {
        ReplayPolicy {
            schema_version: "1.0".to_owned(),
            late_data_policy,
            watermark_ns: (late_data_policy == LateDataPolicy::ReorderWithinWatermark)
                .then_some(10),
            duplicate_policy: DuplicatePolicy::Ignore,
            gap_policy: GapPolicy::FlagAndRecoverOnQuote,
            outside_session_policy: OutsideSessionPolicy::Flag,
            feed_latency_ns: 2,
            decision_latency_ns: 3,
            stale_quote_ns: 10,
            reset_on_session: true,
            windows: BTreeMap::from([
                ("events_2".to_owned(), WindowSpec::EventCount { count: 2 }),
                ("time_10".to_owned(), WindowSpec::Time { duration_ns: 10 }),
                (
                    "volume_15".to_owned(),
                    WindowSpec::Volume { quantity_units: 15 },
                ),
                (
                    "dollar_1500".to_owned(),
                    WindowSpec::Dollar {
                        notional_units: 1_500,
                    },
                ),
            ]),
        }
    }

    fn base_event(offset: i64, sequence: u64, record: &str, event: MarketEvent) -> ReplayEvent {
        ReplayEvent {
            event_time: ts(offset),
            receive_time: Some(ts(offset + 1)),
            available_at: ts(offset + 1),
            trading_date: 20_000,
            venue: "XTEST".to_owned(),
            instrument_id: 1,
            channel_id: Some(7),
            sequence: Some(sequence),
            source_id: "fixture".to_owned(),
            source_record_id: Some(record.to_owned()),
            quality_flags: 0,
            event,
        }
    }

    fn quote(
        offset: i64,
        sequence: u64,
        record: &str,
        bid: i64,
        bid_quantity: i64,
        ask: i64,
        ask_quantity: i64,
    ) -> ReplayEvent {
        base_event(
            offset,
            sequence,
            record,
            MarketEvent::Quote(QuoteEvent {
                bid_price_units: Some(bid),
                bid_quantity_units: Some(bid_quantity),
                ask_price_units: Some(ask),
                ask_quantity_units: Some(ask_quantity),
                quote_condition: QuoteCondition::Normal,
            }),
        )
    }

    fn trade(
        offset: i64,
        sequence: u64,
        record: &str,
        price: i64,
        quantity: i64,
        side: AggressorSide,
    ) -> ReplayEvent {
        base_event(
            offset,
            sequence,
            record,
            MarketEvent::Trade(TradeEvent {
                trade_id: Some(record.to_owned()),
                price_units: price,
                quantity_units: quantity,
                aggressor_side: side,
                trade_type: TradeType::Regular,
                is_cancelled: false,
            }),
        )
    }

    #[test]
    fn l1_features_and_four_window_clocks_are_hand_checkable() {
        let mut engine =
            ReplayEngine::new(policy(LateDataPolicy::Reject), vec![session()]).unwrap();
        let first = engine
            .ingest(quote(0, 1, "q1", 100, 10, 102, 30))
            .unwrap()
            .emissions
            .pop()
            .unwrap();
        assert_eq!(first.available_at, ts(6));
        assert_eq!(first.features.mid_units, Some(101.0));
        assert_eq!(first.features.spread_units, Some(2));
        assert_eq!(first.features.microprice_units, Some(100.5));
        assert_eq!(first.features.book_imbalance, Some(-0.5));

        engine
            .ingest(trade(2, 2, "t1", 102, 10, AggressorSide::Buy))
            .unwrap();
        let second_trade = engine
            .ingest(trade(4, 3, "t2", 100, 5, AggressorSide::Sell))
            .unwrap()
            .emissions
            .pop()
            .unwrap();
        let count = &second_trade.windows["events_2"];
        assert!(count.complete);
        assert_eq!(count.trade_count, 2);
        assert_eq!(count.volume_units, 15);
        assert_eq!(count.notional_units, 1_520);
        assert_eq!(count.signed_volume_units, 5);
        assert_eq!(count.vwap_units, Some(1_520.0 / 15.0));
        assert_eq!(count.price_return, Some(-2.0 / 102.0));
        assert!(second_trade.windows["volume_15"].complete);
        assert!(second_trade.windows["dollar_1500"].complete);
        assert!(!second_trade.windows["time_10"].complete);

        let next_quote = engine
            .ingest(quote(5, 4, "q2", 101, 20, 103, 10))
            .unwrap()
            .emissions
            .pop()
            .unwrap();
        assert_eq!(next_quote.features.order_flow_imbalance_units, Some(50));
        assert_eq!(next_quote.features.book_imbalance, Some(1.0 / 3.0));
    }

    #[test]
    fn watermark_reorder_checkpoint_restore_matches_continuous_replay() {
        let events = [
            quote(10, 1, "q1", 100, 10, 102, 10),
            trade(20, 3, "t2", 102, 2, AggressorSide::Buy),
            trade(15, 2, "t1", 101, 1, AggressorSide::Sell),
            quote(40, 4, "q2", 101, 12, 103, 8),
        ];
        let mut continuous = ReplayEngine::new(
            policy(LateDataPolicy::ReorderWithinWatermark),
            vec![session()],
        )
        .unwrap();
        let mut continuous_output = ReplayStep::default();
        for event in events.clone() {
            continuous_output.extend(continuous.ingest(event).unwrap());
        }
        continuous_output.extend(continuous.finish().unwrap());

        let mut first = ReplayEngine::new(
            policy(LateDataPolicy::ReorderWithinWatermark),
            vec![session()],
        )
        .unwrap();
        let mut restored_output = ReplayStep::default();
        for event in events[..3].iter().cloned() {
            restored_output.extend(first.ingest(event).unwrap());
        }
        let checkpoint = first.checkpoint().unwrap();
        checkpoint.verify_hash().unwrap();
        assert_eq!(checkpoint.pending.len(), 2);
        let wire = serde_json::to_vec(&checkpoint).unwrap();
        let decoded: ReplayCheckpoint = serde_json::from_slice(&wire).unwrap();
        let mut restored = ReplayEngine::restore(
            policy(LateDataPolicy::ReorderWithinWatermark),
            vec![session()],
            &decoded,
        )
        .unwrap();
        restored_output.extend(restored.ingest(events[3].clone()).unwrap());
        restored_output.extend(restored.finish().unwrap());
        assert_eq!(restored_output, continuous_output);
        assert_eq!(
            restored.checkpoint().unwrap(),
            continuous.checkpoint().unwrap()
        );

        let mut tampered = checkpoint;
        tampered.processed_events += 1;
        assert!(matches!(
            tampered.verify_hash(),
            Err(ReplayError::CheckpointHashMismatch { .. })
        ));
    }

    #[test]
    fn gap_duplicate_and_late_policies_are_observable_and_atomic() {
        let mut engine =
            ReplayEngine::new(policy(LateDataPolicy::Ignore), vec![session()]).unwrap();
        engine.ingest(quote(10, 1, "q1", 100, 10, 102, 10)).unwrap();
        let gap = engine.ingest(quote(20, 3, "q3", 101, 10, 103, 10)).unwrap();
        assert_eq!(gap.diagnostics[0].code, ReplayDiagnosticCode::SequenceGap);
        assert_ne!(gap.emissions[0].quality_flags & QUALITY_SEQUENCE_GAP, 0);
        assert!(gap.emissions[0].state.quote.as_ref().unwrap().valid);
        let duplicate = engine.ingest(quote(20, 3, "q3", 101, 10, 103, 10)).unwrap();
        assert_eq!(
            duplicate.diagnostics[0].code,
            ReplayDiagnosticCode::DuplicateIgnored
        );
        let late = engine
            .ingest(quote(15, 2, "q2-late", 100, 9, 102, 11))
            .unwrap();
        assert_eq!(late.diagnostics[0].code, ReplayDiagnosticCode::LateIgnored);
        assert_eq!(engine.processed_events(), 2);
        assert_eq!(engine.ignored_events(), 2);

        let mut strict_policy = policy(LateDataPolicy::Reject);
        strict_policy.gap_policy = GapPolicy::Reject;
        let mut strict = ReplayEngine::new(strict_policy, vec![session()]).unwrap();
        strict.ingest(quote(10, 1, "s1", 100, 10, 102, 10)).unwrap();
        assert!(matches!(
            strict.ingest(quote(20, 3, "s3", 101, 10, 103, 10)),
            Err(ReplayError::SequenceGap { .. })
        ));
        assert_eq!(strict.processed_events(), 1);
        strict.ingest(quote(15, 2, "s2", 100, 11, 102, 9)).unwrap();
        assert_eq!(strict.processed_events(), 2);
    }

    #[test]
    fn stale_crossed_halted_and_outside_session_states_are_explicit() {
        let mut engine =
            ReplayEngine::new(policy(LateDataPolicy::Reject), vec![session()]).unwrap();
        let crossed = engine
            .ingest(quote(1, 1, "crossed", 102, 10, 102, 10))
            .unwrap()
            .emissions
            .pop()
            .unwrap();
        assert_ne!(crossed.quality_flags & QUALITY_CROSSED_LOCKED, 0);
        assert!(crossed.features.mid_units.is_none());
        engine
            .ingest(quote(2, 2, "normal", 100, 10, 102, 10))
            .unwrap();
        let stale = engine
            .ingest(trade(20, 3, "stale-trade", 102, 1, AggressorSide::Buy))
            .unwrap()
            .emissions
            .pop()
            .unwrap();
        assert_ne!(stale.quality_flags & QUALITY_STALE_QUOTE, 0);

        let mut halted = quote(21, 4, "halted", 100, 10, 102, 10);
        if let MarketEvent::Quote(quote) = &mut halted.event {
            quote.quote_condition = QuoteCondition::Halted;
        }
        let halted = engine.ingest(halted).unwrap().emissions.pop().unwrap();
        assert_ne!(halted.quality_flags & QUALITY_HALTED, 0);
        assert!(!halted.state.quote.as_ref().unwrap().valid);

        let outside = engine
            .ingest(quote(1_001, 5, "outside", 100, 10, 102, 10))
            .unwrap()
            .emissions
            .pop()
            .unwrap();
        assert_ne!(outside.quality_flags & QUALITY_OUTSIDE_SESSION, 0);
    }

    #[test]
    fn checkpoint_is_atomically_published_and_verified_before_restore() {
        use fh_batch::{
            ArtifactInputs, ArtifactPayload, ArtifactType, publish_artifact, read_verified_json,
        };
        use fh_types::ObjectId;

        let mut engine = ReplayEngine::new(
            policy(LateDataPolicy::ReorderWithinWatermark),
            vec![session()],
        )
        .unwrap();
        engine.ingest(quote(10, 1, "q1", 100, 10, 102, 10)).unwrap();
        engine
            .ingest(trade(15, 2, "t1", 101, 2, AggressorSide::Buy))
            .unwrap();
        let checkpoint = engine.checkpoint().unwrap();
        let bytes = canonical_json_bytes(&checkpoint).unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let experiment_id = ObjectId::new();
        let attempt_id = ObjectId::new();
        let published = publish_artifact(
            workspace.path(),
            experiment_id,
            attempt_id,
            ArtifactInputs {
                snapshot_manifest_hash: ContentHash::digest(b"snapshot"),
                plan_hash: ContentHash::digest(b"replay-plan"),
                split_plan_hash: ContentHash::digest(b"split"),
                evaluation_plan_hash: ContentHash::digest(b"evaluation"),
                simulation_policy_hash: None,
                engine_build_id: "fh-replay-test".to_owned(),
            },
            ArtifactType::Checkpoint,
            &[ArtifactPayload::Json {
                role: "replay_checkpoint",
                file_name: "replay-checkpoint.json",
                bytes: &bytes,
            }],
        )
        .unwrap();
        let decoded: ReplayCheckpoint =
            read_verified_json(workspace.path(), &published.manifest, "replay_checkpoint").unwrap();
        let restored = ReplayEngine::restore(
            policy(LateDataPolicy::ReorderWithinWatermark),
            vec![session()],
            &decoded,
        )
        .unwrap();
        assert_eq!(restored.checkpoint().unwrap(), checkpoint);

        let output = &published.manifest.outputs[0];
        std::fs::write(workspace.path().join(&output.uri), b"tampered").unwrap();
        assert!(
            read_verified_json::<ReplayCheckpoint>(
                workspace.path(),
                &published.manifest,
                "replay_checkpoint"
            )
            .is_err()
        );
    }
}
