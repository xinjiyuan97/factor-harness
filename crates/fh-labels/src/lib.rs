//! Label contracts and forward-looking computation isolated from Factor runtime.

use std::collections::{BTreeMap, VecDeque};

use fh_ir::DurationValue;
use fh_replay::{
    QUALITY_AUCTION, QUALITY_CROSSED_LOCKED, QUALITY_HALTED, QUALITY_INVALID_PRICE,
    QUALITY_OUTSIDE_SESSION, QUALITY_STALE_QUOTE, ReplayEmission, ReplaySession,
};
use fh_types::{CanonicalJsonError, ContentHash, TimestampNs, hash_canonical_json};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const LABEL_QUALITY_MISSING_PRICE: u32 = 1 << 16;
pub const LABEL_QUALITY_CENSORED: u32 = 1 << 17;
pub const LABEL_QUALITY_SESSION_CROSSING: u32 = 1 << 18;
pub const LABEL_QUALITY_QUOTE_TOO_YOUNG: u32 = 1 << 19;
pub const LABEL_QUALITY_UNEXECUTABLE: u32 = 1 << 20;

/// Strict, immutable `LabelSpec` v1.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LabelSpec {
    pub schema_version: String,
    pub name: String,
    pub clock: LabelClock,
    pub observation_price: PriceBasis,
    pub horizon: LabelHorizon,
    pub target_price: PriceBasis,
    pub return_kind: ReturnKind,
    pub session_crossing: SessionCrossing,
    pub censor_policy: CensorPolicy,
    pub minimum_quote_age: DurationValue,
}

impl LabelSpec {
    /// Parses and validates strict `LabelSpec` JSON.
    ///
    /// # Errors
    ///
    /// Returns an error for malformed JSON, unknown fields/version, invalid names, or a
    /// zero event-count horizon.
    pub fn parse_json(source: &str) -> Result<Self, LabelError> {
        let spec: Self = serde_json::from_str(source)?;
        spec.validate()?;
        Ok(spec)
    }

    /// Validates immutable label semantics.
    ///
    /// # Errors
    ///
    /// Returns an error for unsupported versions, invalid names, or empty horizons.
    pub fn validate(&self) -> Result<(), LabelError> {
        if self.schema_version != "1.0" {
            return Err(LabelError::UnsupportedVersion(self.schema_version.clone()));
        }
        if self.name.is_empty()
            || !self.name.bytes().enumerate().all(|(index, byte)| {
                byte.is_ascii_lowercase() || byte == b'_' || (index > 0 && byte.is_ascii_digit())
            })
        {
            return Err(LabelError::InvalidName(self.name.clone()));
        }
        if matches!(
            self.horizon,
            LabelHorizon::EventCount { count: 0 } | LabelHorizon::Volume { quantity_units: 0 }
        ) {
            return Err(LabelError::EmptyHorizon);
        }
        Ok(())
    }

    /// Computes the canonical content identity of the label definition.
    ///
    /// # Errors
    ///
    /// Returns an error if canonical serialization fails.
    pub fn content_hash(&self) -> Result<ContentHash, LabelError> {
        hash_canonical_json(self).map_err(LabelError::Canonical)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LabelClock {
    Bar,
    Event,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PriceBasis {
    Close,
    Mid,
    Microprice,
    NextExecutable { side: PriceSide },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PriceSide {
    Buy,
    Sell,
    SignalDependent,
    Exit,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LabelHorizon {
    CalendarTime { duration: DurationValue },
    TradingTime { duration: DurationValue },
    EventCount { count: u64 },
    Volume { quantity_units: u64 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReturnKind {
    Simple,
    Log,
    Difference,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionCrossing {
    Allow,
    Invalidate,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CensorPolicy {
    MarkInvalid,
    Drop,
}

/// Policy-owned direction used only to resolve `signal_dependent`/`exit` executable prices.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LabelDirection {
    Buy,
    Sell,
}

/// One normalized price observation supplied only to the Label Engine.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PriceObservation {
    pub instrument_id: u64,
    pub event_time: TimestampNs,
    #[serde(default)]
    pub available_at: Option<TimestampNs>,
    #[serde(default)]
    pub trading_date: i32,
    pub session_id: u32,
    #[serde(default)]
    pub trading_time_ns: Option<i128>,
    #[serde(default)]
    pub cumulative_volume_units: i128,
    #[serde(default)]
    pub quote_event_time: Option<TimestampNs>,
    pub close: Option<f64>,
    pub bid: Option<f64>,
    pub ask: Option<f64>,
    pub microprice: Option<f64>,
    #[serde(default)]
    pub quality_flags: u32,
}

/// Forward label output. It deliberately has no strategy-readable `available_at` field.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LabelValue {
    pub instrument_id: u64,
    pub observation_time: TimestampNs,
    pub horizon_end: TimestampNs,
    pub value_f64: Option<f64>,
    pub price_basis: String,
    pub is_censored: bool,
    pub is_valid: bool,
    pub quality_flags: u32,
}

/// Pure deterministic forward label engine.
#[derive(Clone, Copy, Debug, Default)]
pub struct LabelEngine;

impl LabelEngine {
    /// Computes labels after sorting by instrument/event time.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid specs, duplicate observation keys, non-finite prices,
    /// timestamp overflow, or event-count conversion overflow.
    pub fn compute(
        &self,
        spec: &LabelSpec,
        observations: &[PriceObservation],
    ) -> Result<Vec<LabelValue>, LabelError> {
        Self::compute_inner(spec, observations, None)
    }

    /// Computes direction-resolved executable labels without changing the immutable `LabelSpec`.
    ///
    /// The direction must come from the Rust evaluation layer; it is not accepted from an Agent
    /// tool request. Explicit buy/sell bases ignore it, while `signal_dependent` and `exit` use it.
    ///
    /// # Errors
    ///
    /// Returns the same validation/computation failures as [`Self::compute`].
    pub fn compute_directional(
        &self,
        spec: &LabelSpec,
        observations: &[PriceObservation],
        direction: LabelDirection,
    ) -> Result<Vec<LabelValue>, LabelError> {
        Self::compute_inner(spec, observations, Some(direction))
    }

    fn compute_inner(
        spec: &LabelSpec,
        observations: &[PriceObservation],
        direction: Option<LabelDirection>,
    ) -> Result<Vec<LabelValue>, LabelError> {
        spec.validate()?;
        validate_direction(spec, direction)?;
        validate_prices(observations)?;
        let mut grouped = BTreeMap::<u64, Vec<&PriceObservation>>::new();
        for observation in observations {
            grouped
                .entry(observation.instrument_id)
                .or_default()
                .push(observation);
        }
        let mut output = Vec::new();
        for rows in grouped.values_mut() {
            rows.sort_by_key(|row| row.event_time);
            for pair in rows.windows(2) {
                if pair[0].event_time == pair[1].event_time {
                    return Err(LabelError::DuplicateObservation {
                        instrument_id: pair[0].instrument_id,
                        event_time: pair[0].event_time,
                    });
                }
            }
            for (index, observation) in rows.iter().enumerate() {
                let target = find_target(spec.horizon, rows, index)?;
                let label = build_label(spec, observation, target, direction);
                if spec.censor_policy != CensorPolicy::Drop || !label.is_censored {
                    output.push(label);
                }
            }
        }
        output.sort_by_key(|label| (label.observation_time, label.instrument_id));
        Ok(output)
    }
}

/// Converts verified replay emissions into the only observation shape accepted by the label
/// engine. Invalid/stale/halted/crossed/outside-session quotes never become executable prices.
///
/// # Errors
///
/// Returns an error when an emission cannot be mapped to exactly one configured session, session
/// durations overflow, or cumulative replay facts regress.
pub fn observations_from_replay(
    emissions: &[ReplayEmission],
    sessions: &[ReplaySession],
) -> Result<Vec<PriceObservation>, LabelError> {
    let trading_clock = trading_clock_offsets(sessions)?;
    let mut canonical = emissions.iter().collect::<Vec<_>>();
    canonical.sort_by_key(|row| row.replay_key.clone());
    let mut timestamp_states = BTreeMap::new();
    for emission in canonical {
        timestamp_states.insert((emission.instrument_id, emission.event_time), emission);
    }
    let mut last_volume = BTreeMap::<(u64, i32, u32), i128>::new();
    let mut output = Vec::with_capacity(timestamp_states.len());
    for emission in timestamp_states.into_values() {
        let session_id = emission.session_id.ok_or(LabelError::MissingSession)?;
        let key = (emission.venue.clone(), emission.trading_date, session_id);
        let (session_start, clock_start) = trading_clock
            .get(&key)
            .copied()
            .ok_or(LabelError::MissingSession)?;
        let elapsed = i128::from(
            emission
                .event_time
                .unix_nanos()
                .checked_sub(session_start.unix_nanos())
                .ok_or(LabelError::HorizonOverflow)?,
        );
        let trading_time_ns = clock_start
            .checked_add(elapsed)
            .ok_or(LabelError::HorizonOverflow)?;
        let cumulative_volume_units = emission.state.cumulative_volume_units;
        if last_volume
            .insert(
                (emission.instrument_id, emission.trading_date, session_id),
                cumulative_volume_units,
            )
            .is_some_and(|previous| cumulative_volume_units < previous)
        {
            return Err(LabelError::CumulativeVolumeRegression {
                instrument_id: emission.instrument_id,
            });
        }
        let quote = emission.state.quote.as_ref();
        let quote_usable = quote.is_some_and(|book| {
            book.valid
                && !book.halted
                && emission.quality_flags
                    & (QUALITY_OUTSIDE_SESSION
                        | QUALITY_INVALID_PRICE
                        | QUALITY_STALE_QUOTE
                        | QUALITY_HALTED
                        | QUALITY_AUCTION
                        | QUALITY_CROSSED_LOCKED)
                    == 0
        });
        output.push(PriceObservation {
            instrument_id: emission.instrument_id,
            event_time: emission.event_time,
            available_at: Some(emission.available_at),
            trading_date: emission.trading_date,
            session_id,
            trading_time_ns: Some(trading_time_ns),
            cumulative_volume_units,
            quote_event_time: quote.map(|book| book.event_time),
            close: emission.state.last_trade_price_units.map(i64_to_f64),
            bid: quote_usable
                .then_some(quote.map(|book| i64_to_f64(book.bid_price_units)))
                .flatten(),
            ask: quote_usable
                .then_some(quote.map(|book| i64_to_f64(book.ask_price_units)))
                .flatten(),
            microprice: quote_usable
                .then_some(emission.features.microprice_units)
                .flatten(),
            quality_flags: emission.quality_flags,
        });
    }
    Ok(output)
}

fn find_target<'a>(
    horizon: LabelHorizon,
    rows: &[&'a PriceObservation],
    index: usize,
) -> Result<Option<&'a PriceObservation>, LabelError> {
    match horizon {
        LabelHorizon::EventCount { count } => {
            let offset = usize::try_from(count).map_err(|_| LabelError::HorizonOverflow)?;
            Ok(index
                .checked_add(offset)
                .and_then(|target| rows.get(target))
                .copied())
        }
        LabelHorizon::CalendarTime { duration } => {
            let end = rows[index]
                .event_time
                .unix_nanos()
                .checked_add(duration.nanos())
                .ok_or(LabelError::HorizonOverflow)?;
            Ok(rows
                .iter()
                .skip(index + 1)
                .find(|row| row.event_time.unix_nanos() >= end)
                .copied())
        }
        LabelHorizon::TradingTime { duration } => {
            let start = rows[index]
                .trading_time_ns
                .ok_or(LabelError::MissingTradingClock)?;
            let end = start
                .checked_add(i128::from(duration.nanos()))
                .ok_or(LabelError::HorizonOverflow)?;
            Ok(rows
                .iter()
                .skip(index + 1)
                .find(|row| row.trading_time_ns.is_some_and(|clock| clock >= end))
                .copied())
        }
        LabelHorizon::Volume { quantity_units } => {
            let end = rows[index]
                .cumulative_volume_units
                .checked_add(i128::from(quantity_units))
                .ok_or(LabelError::HorizonOverflow)?;
            Ok(rows
                .iter()
                .skip(index + 1)
                .find(|row| row.cumulative_volume_units >= end)
                .copied())
        }
    }
}

fn build_label(
    spec: &LabelSpec,
    observation: &PriceObservation,
    target: Option<&PriceObservation>,
    direction: Option<LabelDirection>,
) -> LabelValue {
    let Some(target) = target else {
        return censored_label(
            spec,
            observation,
            observation.event_time,
            LABEL_QUALITY_CENSORED,
        );
    };
    if spec.session_crossing == SessionCrossing::Invalidate
        && (observation.trading_date, observation.session_id)
            != (target.trading_date, target.session_id)
    {
        return censored_label(
            spec,
            observation,
            target.event_time,
            LABEL_QUALITY_CENSORED | LABEL_QUALITY_SESSION_CROSSING,
        );
    }
    let entry_direction = price_direction(&spec.observation_price, direction);
    let start = select_price(
        &spec.observation_price,
        observation,
        direction,
        entry_direction,
    );
    let end = select_price(&spec.target_price, target, direction, entry_direction);
    let quote_age_valid = basis_quote_age_valid(spec, &spec.observation_price, observation)
        && basis_quote_age_valid(spec, &spec.target_price, target);
    let value = start
        .zip(end)
        .filter(|_| quote_age_valid)
        .and_then(|(start, end)| match spec.return_kind {
            ReturnKind::Simple => (start != 0.0).then_some(end / start - 1.0),
            ReturnKind::Log => (start > 0.0 && end > 0.0).then(|| (end / start).ln()),
            ReturnKind::Difference => Some(end - start),
        });
    LabelValue {
        instrument_id: observation.instrument_id,
        observation_time: observation.event_time,
        horizon_end: target.event_time,
        value_f64: value.filter(|value| value.is_finite()),
        price_basis: price_basis_name(&spec.target_price).to_owned(),
        is_censored: false,
        is_valid: value.is_some_and(f64::is_finite),
        quality_flags: observation.quality_flags
            | target.quality_flags
            | if value.is_none() {
                LABEL_QUALITY_MISSING_PRICE
                    | if quote_age_valid {
                        0
                    } else {
                        LABEL_QUALITY_QUOTE_TOO_YOUNG
                    }
                    | if uses_executable_price(spec) {
                        LABEL_QUALITY_UNEXECUTABLE
                    } else {
                        0
                    }
            } else {
                0
            },
    }
}

fn censored_label(
    spec: &LabelSpec,
    observation: &PriceObservation,
    horizon_end: TimestampNs,
    reason_flags: u32,
) -> LabelValue {
    LabelValue {
        instrument_id: observation.instrument_id,
        observation_time: observation.event_time,
        horizon_end,
        value_f64: None,
        price_basis: price_basis_name(&spec.target_price).to_owned(),
        is_censored: true,
        is_valid: false,
        quality_flags: observation.quality_flags | reason_flags,
    }
}

fn select_price(
    basis: &PriceBasis,
    row: &PriceObservation,
    requested_direction: Option<LabelDirection>,
    entry_direction: Option<LabelDirection>,
) -> Option<f64> {
    match basis {
        PriceBasis::Close => row.close,
        PriceBasis::Mid => row.bid.zip(row.ask).map(|(bid, ask)| bid.midpoint(ask)),
        PriceBasis::Microprice => row.microprice,
        PriceBasis::NextExecutable { side } => match side {
            PriceSide::Buy => row.ask,
            PriceSide::Sell => row.bid,
            PriceSide::SignalDependent => match requested_direction? {
                LabelDirection::Buy => row.ask,
                LabelDirection::Sell => row.bid,
            },
            PriceSide::Exit => match entry_direction.or(requested_direction)? {
                LabelDirection::Buy => row.bid,
                LabelDirection::Sell => row.ask,
            },
        },
    }
}

fn price_basis_name(basis: &PriceBasis) -> &'static str {
    match basis {
        PriceBasis::Close => "close",
        PriceBasis::Mid => "mid",
        PriceBasis::Microprice => "microprice",
        PriceBasis::NextExecutable { .. } => "next_executable",
    }
}

fn price_direction(
    basis: &PriceBasis,
    requested: Option<LabelDirection>,
) -> Option<LabelDirection> {
    match basis {
        PriceBasis::NextExecutable {
            side: PriceSide::Buy,
        } => Some(LabelDirection::Buy),
        PriceBasis::NextExecutable {
            side: PriceSide::Sell,
        } => Some(LabelDirection::Sell),
        PriceBasis::NextExecutable {
            side: PriceSide::SignalDependent | PriceSide::Exit,
        }
        | PriceBasis::Close
        | PriceBasis::Mid
        | PriceBasis::Microprice => requested,
    }
}

fn validate_direction(
    spec: &LabelSpec,
    direction: Option<LabelDirection>,
) -> Result<(), LabelError> {
    let needs_direction = [&spec.observation_price, &spec.target_price]
        .into_iter()
        .any(|basis| {
            matches!(
                basis,
                PriceBasis::NextExecutable {
                    side: PriceSide::SignalDependent | PriceSide::Exit
                }
            )
        });
    let explicit_entry = matches!(
        spec.observation_price,
        PriceBasis::NextExecutable {
            side: PriceSide::Buy | PriceSide::Sell
        }
    );
    if direction.is_none() && needs_direction && !explicit_entry {
        return Err(LabelError::DirectionRequired);
    }
    Ok(())
}

fn basis_quote_age_valid(spec: &LabelSpec, basis: &PriceBasis, row: &PriceObservation) -> bool {
    if !uses_quote_price(basis) {
        return true;
    }
    row.quote_event_time.is_some_and(|quote_time| {
        row.event_time
            .unix_nanos()
            .checked_sub(quote_time.unix_nanos())
            .is_some_and(|age| age >= spec.minimum_quote_age.nanos())
    })
}

const fn uses_quote_price(basis: &PriceBasis) -> bool {
    matches!(
        basis,
        PriceBasis::Mid | PriceBasis::Microprice | PriceBasis::NextExecutable { .. }
    )
}

fn uses_executable_price(spec: &LabelSpec) -> bool {
    matches!(spec.observation_price, PriceBasis::NextExecutable { .. })
        || matches!(spec.target_price, PriceBasis::NextExecutable { .. })
}

type TradingClockKey = (String, i32, u32);

fn trading_clock_offsets(
    sessions: &[ReplaySession],
) -> Result<BTreeMap<TradingClockKey, (TimestampNs, i128)>, LabelError> {
    let mut ordered = sessions.iter().collect::<Vec<_>>();
    ordered.sort_by_key(|session| {
        (
            session.venue.as_str(),
            session.trading_date,
            session.start,
            session.session_id,
        )
    });
    let mut clocks = BTreeMap::<String, i128>::new();
    let mut output = BTreeMap::new();
    for session in ordered {
        let duration = session
            .end
            .unix_nanos()
            .checked_sub(session.start.unix_nanos())
            .filter(|duration| *duration > 0)
            .ok_or(LabelError::InvalidSession)?;
        let clock = clocks.entry(session.venue.clone()).or_default();
        let key = (
            session.venue.clone(),
            session.trading_date,
            session.session_id,
        );
        if output.insert(key, (session.start, *clock)).is_some() {
            return Err(LabelError::DuplicateSession);
        }
        *clock = clock
            .checked_add(i128::from(duration))
            .ok_or(LabelError::HorizonOverflow)?;
    }
    Ok(output)
}

#[allow(clippy::cast_precision_loss)]
fn i64_to_f64(value: i64) -> f64 {
    value as f64
}

fn validate_prices(observations: &[PriceObservation]) -> Result<(), LabelError> {
    let mut recent = VecDeque::new();
    for observation in observations {
        for value in [
            observation.close,
            observation.bid,
            observation.ask,
            observation.microprice,
        ]
        .into_iter()
        .flatten()
        {
            if !value.is_finite() || value <= 0.0 {
                return Err(LabelError::InvalidPrice);
            }
        }
        recent.push_back(observation.event_time);
        if recent.len() > 2 {
            recent.pop_front();
        }
    }
    Ok(())
}

/// Label contract or computation failure.
#[derive(Debug, Error)]
pub enum LabelError {
    #[error("invalid LabelSpec JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("LabelSpec canonical hashing failed: {0}")]
    Canonical(#[from] CanonicalJsonError),
    #[error("unsupported LabelSpec version '{0}'")]
    UnsupportedVersion(String),
    #[error("invalid label name '{0}'")]
    InvalidName(String),
    #[error("label horizon cannot be empty")]
    EmptyHorizon,
    #[error("signal-dependent or exit executable label requires a Rust-owned direction")]
    DirectionRequired,
    #[error("label horizon arithmetic overflow")]
    HorizonOverflow,
    #[error("trading-time horizon requires a replay-derived trading clock")]
    MissingTradingClock,
    #[error("replay emission is not mapped to a configured session")]
    MissingSession,
    #[error("invalid replay session duration")]
    InvalidSession,
    #[error("duplicate replay session identity")]
    DuplicateSession,
    #[error("cumulative replay volume regressed for instrument {instrument_id}")]
    CumulativeVolumeRegression { instrument_id: u64 },
    #[error("label price must be positive and finite")]
    InvalidPrice,
    #[error("duplicate observation for instrument {instrument_id} at {event_time}")]
    DuplicateObservation {
        instrument_id: u64,
        event_time: TimestampNs,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use fh_ir::LateDataPolicy;
    use fh_replay::{
        DuplicatePolicy, GapPolicy, MarketEvent, OutsideSessionPolicy, QuoteCondition, QuoteEvent,
        ReplayEngine, ReplayEvent, ReplayPolicy, SessionPhase,
    };

    fn timestamp(value: i64) -> TimestampNs {
        TimestampNs::from_unix_nanos(value)
    }

    fn spec(session_crossing: SessionCrossing) -> LabelSpec {
        LabelSpec {
            schema_version: "1.0".to_owned(),
            name: "forward_return".to_owned(),
            clock: LabelClock::Event,
            observation_price: PriceBasis::Mid,
            horizon: LabelHorizon::EventCount { count: 1 },
            target_price: PriceBasis::Mid,
            return_kind: ReturnKind::Simple,
            session_crossing,
            censor_policy: CensorPolicy::MarkInvalid,
            minimum_quote_age: DurationValue::from_nanos(0).unwrap(),
        }
    }

    fn observation(
        event_time: i64,
        trading_time_ns: i128,
        session_id: u32,
        cumulative_volume_units: i128,
        bid: f64,
        ask: f64,
    ) -> PriceObservation {
        PriceObservation {
            instrument_id: 1,
            event_time: timestamp(event_time),
            available_at: Some(timestamp(event_time)),
            trading_date: 20_000,
            session_id,
            trading_time_ns: Some(trading_time_ns),
            cumulative_volume_units,
            quote_event_time: Some(timestamp(event_time)),
            close: None,
            bid: Some(bid),
            ask: Some(ask),
            microprice: Some(bid.midpoint(ask)),
            quality_flags: 0,
        }
    }

    #[test]
    fn horizon_and_session_crossing_are_explicit() {
        let observations = vec![
            PriceObservation {
                instrument_id: 1,
                event_time: timestamp(1),
                available_at: Some(timestamp(1)),
                trading_date: 20_000,
                session_id: 1,
                trading_time_ns: Some(1),
                cumulative_volume_units: 0,
                quote_event_time: Some(timestamp(1)),
                close: None,
                bid: Some(9.0),
                ask: Some(11.0),
                microprice: None,
                quality_flags: 0,
            },
            PriceObservation {
                instrument_id: 1,
                event_time: timestamp(2),
                available_at: Some(timestamp(2)),
                trading_date: 20_000,
                session_id: 2,
                trading_time_ns: Some(2),
                cumulative_volume_units: 0,
                quote_event_time: Some(timestamp(2)),
                close: None,
                bid: Some(11.0),
                ask: Some(13.0),
                microprice: None,
                quality_flags: 0,
            },
        ];
        let invalidated = LabelEngine
            .compute(&spec(SessionCrossing::Invalidate), &observations)
            .unwrap();
        assert!(invalidated[0].is_censored);
        let allowed = LabelEngine
            .compute(&spec(SessionCrossing::Allow), &observations)
            .unwrap();
        assert!((allowed[0].value_f64.unwrap() - 0.2).abs() < 1e-12);
        assert!(allowed[1].is_censored);
    }

    #[test]
    fn label_identity_is_deterministic() {
        let left = spec(SessionCrossing::Invalidate);
        let right = spec(SessionCrossing::Invalidate);
        assert_eq!(left.content_hash().unwrap(), right.content_hash().unwrap());
    }

    #[test]
    fn event_time_volume_and_trading_time_horizons_are_distinct() {
        let observations = vec![
            observation(5, 5, 1, 0, 9.0, 11.0),
            observation(100, 7, 2, 4, 10.0, 12.0),
            observation(102, 11, 2, 10, 11.0, 13.0),
        ];
        let mut volume = spec(SessionCrossing::Allow);
        volume.horizon = LabelHorizon::Volume { quantity_units: 10 };
        let labels = LabelEngine.compute(&volume, &observations).unwrap();
        assert_eq!(labels[0].horizon_end, timestamp(102));
        assert!((labels[0].value_f64.unwrap() - 0.2).abs() < 1e-12);

        let mut trading = spec(SessionCrossing::Allow);
        trading.horizon = LabelHorizon::TradingTime {
            duration: DurationValue::from_nanos(6).unwrap(),
        };
        let labels = LabelEngine.compute(&trading, &observations).unwrap();
        assert_eq!(labels[0].horizon_end, timestamp(102));

        let mut calendar = trading;
        calendar.horizon = LabelHorizon::CalendarTime {
            duration: DurationValue::from_nanos(6).unwrap(),
        };
        let labels = LabelEngine.compute(&calendar, &observations).unwrap();
        assert_eq!(labels[0].horizon_end, timestamp(100));
    }

    #[test]
    fn executable_return_resolves_entry_exit_and_quote_age() {
        let mut executable = spec(SessionCrossing::Allow);
        executable.observation_price = PriceBasis::NextExecutable {
            side: PriceSide::Buy,
        };
        executable.target_price = PriceBasis::NextExecutable {
            side: PriceSide::Exit,
        };
        executable.minimum_quote_age = DurationValue::from_nanos(2).unwrap();
        let mut first = observation(4, 4, 1, 0, 100.0, 102.0);
        first.quote_event_time = Some(timestamp(2));
        let mut second = observation(10, 10, 1, 0, 103.0, 105.0);
        second.quote_event_time = Some(timestamp(8));
        let labels = LabelEngine
            .compute(&executable, &[first.clone(), second])
            .unwrap();
        assert!((labels[0].value_f64.unwrap() - (103.0 / 102.0 - 1.0)).abs() < 1e-12);

        first.quote_event_time = Some(timestamp(3));
        let invalid = LabelEngine
            .compute(
                &executable,
                &[first, observation(10, 10, 1, 0, 103.0, 105.0)],
            )
            .unwrap();
        assert!(!invalid[0].is_valid);
        assert_ne!(invalid[0].quality_flags & LABEL_QUALITY_QUOTE_TOO_YOUNG, 0);

        executable.observation_price = PriceBasis::NextExecutable {
            side: PriceSide::SignalDependent,
        };
        assert!(matches!(
            LabelEngine.compute(&executable, &[]),
            Err(LabelError::DirectionRequired)
        ));
    }

    #[test]
    fn replay_adapter_coalesces_timestamp_by_canonical_tie_breaker() {
        let session = ReplaySession {
            venue: "XTEST".to_owned(),
            trading_date: 20_000,
            session_id: 1,
            phase: SessionPhase::Continuous,
            start: timestamp(0),
            end: timestamp(1_000),
            orders_allowed: true,
            trades_expected: true,
        };
        let policy = ReplayPolicy {
            schema_version: "1.0".to_owned(),
            late_data_policy: LateDataPolicy::Reject,
            watermark_ns: None,
            duplicate_policy: DuplicatePolicy::Reject,
            gap_policy: GapPolicy::Reject,
            outside_session_policy: OutsideSessionPolicy::Reject,
            feed_latency_ns: 0,
            decision_latency_ns: 0,
            stale_quote_ns: 100,
            reset_on_session: true,
            windows: BTreeMap::new(),
        };
        let event = |sequence, record: &str, bid, ask| ReplayEvent {
            event_time: timestamp(10),
            receive_time: Some(timestamp(10)),
            available_at: timestamp(10),
            trading_date: 20_000,
            venue: "XTEST".to_owned(),
            instrument_id: 1,
            channel_id: Some(1),
            sequence: Some(sequence),
            source_id: "fixture".to_owned(),
            source_record_id: Some(record.to_owned()),
            quality_flags: 0,
            event: MarketEvent::Quote(QuoteEvent {
                bid_price_units: Some(bid),
                bid_quantity_units: Some(10),
                ask_price_units: Some(ask),
                ask_quantity_units: Some(10),
                quote_condition: QuoteCondition::Normal,
            }),
        };
        let mut engine = ReplayEngine::new(policy, vec![session.clone()]).unwrap();
        let mut emissions = engine.ingest(event(1, "q1", 100, 102)).unwrap().emissions;
        emissions.extend(engine.ingest(event(2, "q2", 101, 103)).unwrap().emissions);
        let rows = observations_from_replay(&emissions, &[session]).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].bid, Some(101.0));
        assert_eq!(rows[0].ask, Some(103.0));
    }
}
