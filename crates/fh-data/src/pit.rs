use std::collections::BTreeMap;

use fh_types::TimestampNs;
use serde::{Deserialize, Serialize};
use thiserror::Error;

const NANOS_PER_DAY: i64 = 86_400_000_000_000;

/// One versioned row on the left-hand side of a point-in-time join.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DecisionRow<K, V> {
    pub key: K,
    pub observation_time: TimestampNs,
    pub decision_time: TimestampNs,
    pub value: V,
}

/// One right-hand-side fact with separate business and knowledge timestamps.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct VersionedRow<K, V> {
    pub key: K,
    pub effective_at: TimestampNs,
    pub available_at: TimestampNs,
    pub revision_seq: u32,
    pub value: V,
}

/// One deterministic point-in-time join result.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AsOfJoinedRow<K, L, R> {
    pub left: DecisionRow<K, L>,
    pub right: Option<VersionedRow<K, R>>,
}

/// Joins versioned facts without exposing future-effective or not-yet-available rows.
///
/// Eligible right rows satisfy both `effective_at <= observation_time` and
/// `available_at <= decision_time`. The maximum
/// `(effective_at, available_at, revision_seq)` tuple wins. A tied version tuple is
/// rejected because choosing one would make the result input-order-dependent.
///
/// # Errors
///
/// Returns an error when a decision precedes its observation or two eligible right
/// rows have the same winning version tuple.
pub fn point_in_time_asof_join<K, L, R>(
    left: &[DecisionRow<K, L>],
    right: &[VersionedRow<K, R>],
) -> Result<Vec<AsOfJoinedRow<K, L, R>>, PitError>
where
    K: Clone + Eq,
    L: Clone,
    R: Clone,
{
    left.iter()
        .map(|left_row| {
            validate_decision_time(left_row.observation_time, left_row.decision_time)?;
            let mut winner: Option<&VersionedRow<K, R>> = None;
            let mut tied = false;
            for candidate in right.iter().filter(|candidate| {
                candidate.key == left_row.key
                    && candidate.effective_at <= left_row.observation_time
                    && candidate.available_at <= left_row.decision_time
            }) {
                let candidate_version = version_tuple(candidate);
                match winner {
                    None => {
                        winner = Some(candidate);
                        tied = false;
                    }
                    Some(current) => match candidate_version.cmp(&version_tuple(current)) {
                        std::cmp::Ordering::Greater => {
                            winner = Some(candidate);
                            tied = false;
                        }
                        std::cmp::Ordering::Equal => tied = true,
                        std::cmp::Ordering::Less => {}
                    },
                }
            }
            if tied {
                return Err(PitError::AmbiguousVersion);
            }
            Ok(AsOfJoinedRow {
                left: left_row.clone(),
                right: winner.cloned(),
            })
        })
        .collect()
}

fn version_tuple<K, V>(row: &VersionedRow<K, V>) -> (TimestampNs, TimestampNs, u32) {
    (row.effective_at, row.available_at, row.revision_seq)
}

/// One effective-dated Instrument Master row.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct InstrumentRecord {
    pub instrument_id: u64,
    pub venue: String,
    pub symbol: String,
    pub valid_from: TimestampNs,
    pub valid_to: Option<TimestampNs>,
    pub instrument_type: String,
    pub currency: String,
    pub listing_date: Option<i32>,
    pub delisting_date: Option<i32>,
    pub price_scale: u8,
    pub quantity_scale: u8,
    pub lot_size_units: i64,
    pub tick_table_ref: String,
    pub available_at: TimestampNs,
}

/// Validated, deterministic Instrument Master point-in-time index.
#[derive(Clone, Debug)]
pub struct InstrumentMasterIndex {
    records: Vec<InstrumentRecord>,
}

impl InstrumentMasterIndex {
    /// Builds an index and rejects invalid or ambiguous effective intervals.
    ///
    /// # Errors
    ///
    /// Returns an error for inverted intervals, inconsistent listing dates, an
    /// overlapping `(venue, symbol)` mapping, or overlapping versions of one instrument.
    pub fn new(mut records: Vec<InstrumentRecord>) -> Result<Self, PitError> {
        for record in &records {
            validate_interval(record.valid_from, record.valid_to, "instrument")?;
            if let (Some(listing), Some(delisting)) = (record.listing_date, record.delisting_date)
                && listing > delisting
            {
                return Err(PitError::InvalidListingInterval(record.instrument_id));
            }
        }
        reject_instrument_overlaps(&records)?;
        records.sort_by(|left, right| {
            (
                &left.venue,
                &left.symbol,
                left.valid_from,
                left.instrument_id,
            )
                .cmp(&(
                    &right.venue,
                    &right.symbol,
                    right.valid_from,
                    right.instrument_id,
                ))
        });
        Ok(Self { records })
    }

    /// Resolves a symbol as it was effective and knowable at the requested times.
    ///
    /// # Errors
    ///
    /// Returns an error when `decision_time < observation_time`.
    pub fn resolve_symbol(
        &self,
        venue: &str,
        symbol: &str,
        observation_time: TimestampNs,
        decision_time: TimestampNs,
    ) -> Result<Option<&InstrumentRecord>, PitError> {
        validate_decision_time(observation_time, decision_time)?;
        let observation_date = utc_date32(observation_time)?;
        Ok(self.records.iter().find(|record| {
            record.venue == venue
                && record.symbol == symbol
                && active_at(record.valid_from, record.valid_to, observation_time)
                && listed_on(record, observation_date)
                && record.available_at <= decision_time
        }))
    }

    /// Resolves one permanent instrument ID at the requested historical times.
    ///
    /// # Errors
    ///
    /// Returns an error when `decision_time < observation_time`.
    pub fn instrument_at(
        &self,
        instrument_id: u64,
        observation_time: TimestampNs,
        decision_time: TimestampNs,
    ) -> Result<Option<&InstrumentRecord>, PitError> {
        validate_decision_time(observation_time, decision_time)?;
        let observation_date = utc_date32(observation_time)?;
        Ok(self.records.iter().find(|record| {
            record.instrument_id == instrument_id
                && active_at(record.valid_from, record.valid_to, observation_time)
                && listed_on(record, observation_date)
                && record.available_at <= decision_time
        }))
    }

    /// Returns the validated rows in canonical order.
    #[must_use]
    pub fn records(&self) -> &[InstrumentRecord] {
        &self.records
    }
}

fn listed_on(record: &InstrumentRecord, date: i32) -> bool {
    record.listing_date.is_none_or(|listing| listing <= date)
        && record
            .delisting_date
            .is_none_or(|delisting| date <= delisting)
}

fn reject_instrument_overlaps(records: &[InstrumentRecord]) -> Result<(), PitError> {
    for (index, left) in records.iter().enumerate() {
        for right in records.iter().skip(index + 1) {
            if intervals_overlap(
                left.valid_from,
                left.valid_to,
                right.valid_from,
                right.valid_to,
            ) {
                if left.venue == right.venue && left.symbol == right.symbol {
                    return Err(PitError::OverlappingSymbolMapping {
                        venue: left.venue.clone(),
                        symbol: left.symbol.clone(),
                    });
                }
                if left.instrument_id == right.instrument_id {
                    return Err(PitError::OverlappingInstrumentVersion(left.instrument_id));
                }
            }
        }
    }
    Ok(())
}

/// One effective-dated universe membership row. Decimal weights use scale 12.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct UniverseMembershipRecord {
    pub universe_id: String,
    pub instrument_id: u64,
    pub effective_from: TimestampNs,
    pub effective_to: Option<TimestampNs>,
    pub available_at: TimestampNs,
    pub membership_reason: String,
    pub weight_decimal: Option<i128>,
    pub quality_flags: u32,
}

/// Validated point-in-time universe membership index.
#[derive(Clone, Debug)]
pub struct UniverseIndex {
    records: Vec<UniverseMembershipRecord>,
}

impl UniverseIndex {
    /// Builds an index and rejects overlapping intervals for one universe member.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid or overlapping membership intervals.
    pub fn new(mut records: Vec<UniverseMembershipRecord>) -> Result<Self, PitError> {
        for record in &records {
            validate_interval(
                record.effective_from,
                record.effective_to,
                "universe membership",
            )?;
        }
        for (index, left) in records.iter().enumerate() {
            for right in records.iter().skip(index + 1) {
                if left.universe_id == right.universe_id
                    && left.instrument_id == right.instrument_id
                    && intervals_overlap(
                        left.effective_from,
                        left.effective_to,
                        right.effective_from,
                        right.effective_to,
                    )
                {
                    return Err(PitError::OverlappingUniverseMembership {
                        universe_id: left.universe_id.clone(),
                        instrument_id: left.instrument_id,
                    });
                }
            }
        }
        records.sort_by(|left, right| {
            (&left.universe_id, left.effective_from, left.instrument_id).cmp(&(
                &right.universe_id,
                right.effective_from,
                right.instrument_id,
            ))
        });
        Ok(Self { records })
    }

    /// Returns members effective at observation time and known by decision time.
    ///
    /// # Errors
    ///
    /// Returns an error when `decision_time < observation_time`.
    pub fn members_at(
        &self,
        universe_id: &str,
        observation_time: TimestampNs,
        decision_time: TimestampNs,
    ) -> Result<Vec<&UniverseMembershipRecord>, PitError> {
        validate_decision_time(observation_time, decision_time)?;
        let mut members = self
            .records
            .iter()
            .filter(|record| {
                record.universe_id == universe_id
                    && active_at(record.effective_from, record.effective_to, observation_time)
                    && record.available_at <= decision_time
            })
            .collect::<Vec<_>>();
        members.sort_by_key(|record| record.instrument_id);
        Ok(members)
    }

    /// Tests membership under the same point-in-time constraints as `members_at`.
    ///
    /// # Errors
    ///
    /// Returns an error when `decision_time < observation_time`.
    pub fn contains(
        &self,
        universe_id: &str,
        instrument_id: u64,
        observation_time: TimestampNs,
        decision_time: TimestampNs,
    ) -> Result<bool, PitError> {
        Ok(self
            .members_at(universe_id, observation_time, decision_time)?
            .iter()
            .any(|record| record.instrument_id == instrument_id))
    }
}

/// One versioned point-in-time fundamental observation. Decimals use scale 12.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FundamentalObservation {
    pub instrument_id: u64,
    pub field_id: String,
    pub period_start: Option<i32>,
    pub period_end: i32,
    pub fiscal_period: String,
    pub announced_at: TimestampNs,
    pub available_at: TimestampNs,
    pub revision_seq: u32,
    pub value_decimal: Option<i128>,
    pub value_text: Option<String>,
    pub currency: Option<String>,
    pub unit: String,
    pub source_id: String,
    pub quality_flags: u32,
}

/// Validated store for historical fundamental revisions.
#[derive(Clone, Debug)]
pub struct FundamentalStore {
    observations: Vec<FundamentalObservation>,
}

impl FundamentalStore {
    /// Builds a store and validates revision identity and knowledge-time monotonicity.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid periods, conflicting value columns, announcement
    /// times after availability, duplicate revisions, or regressing revision availability.
    pub fn new(mut observations: Vec<FundamentalObservation>) -> Result<Self, PitError> {
        for observation in &observations {
            if observation
                .period_start
                .is_some_and(|start| start > observation.period_end)
            {
                return Err(PitError::InvalidFundamentalPeriod);
            }
            if observation.value_decimal.is_some() && observation.value_text.is_some() {
                return Err(PitError::ConflictingFundamentalValues);
            }
            if observation.announced_at > observation.available_at {
                return Err(PitError::AnnouncementAfterAvailability);
            }
        }
        validate_fundamental_revisions(&observations)?;
        observations
            .sort_by(|left, right| fundamental_sort_key(left).cmp(&fundamental_sort_key(right)));
        Ok(Self { observations })
    }

    /// Selects the latest available revision for an exact report period.
    ///
    /// # Errors
    ///
    /// Returns an error when `decision_time < observation_time`.
    pub fn revision_at(
        &self,
        instrument_id: u64,
        field_id: &str,
        period_end: i32,
        observation_time: TimestampNs,
        decision_time: TimestampNs,
    ) -> Result<Option<&FundamentalObservation>, PitError> {
        validate_decision_time(observation_time, decision_time)?;
        let observation_date = utc_date32(observation_time)?;
        if period_end > observation_date {
            return Ok(None);
        }
        Ok(self
            .observations
            .iter()
            .filter(|observation| {
                observation.instrument_id == instrument_id
                    && observation.field_id == field_id
                    && observation.period_end == period_end
                    && observation.announced_at <= observation_time
                    && observation.available_at <= decision_time
            })
            .max_by_key(|observation| (observation.available_at, observation.revision_seq)))
    }

    /// Selects the newest eligible report period and revision for a field.
    ///
    /// # Errors
    ///
    /// Returns an error when `decision_time < observation_time`.
    pub fn latest_at(
        &self,
        instrument_id: u64,
        field_id: &str,
        observation_time: TimestampNs,
        decision_time: TimestampNs,
    ) -> Result<Option<&FundamentalObservation>, PitError> {
        validate_decision_time(observation_time, decision_time)?;
        let observation_date = utc_date32(observation_time)?;
        Ok(self
            .observations
            .iter()
            .filter(|observation| {
                observation.instrument_id == instrument_id
                    && observation.field_id == field_id
                    && observation.period_end <= observation_date
                    && observation.announced_at <= observation_time
                    && observation.available_at <= decision_time
            })
            .max_by_key(|observation| {
                (
                    observation.period_end,
                    observation.available_at,
                    observation.revision_seq,
                )
            }))
    }

    /// Returns observations in canonical order.
    #[must_use]
    pub fn observations(&self) -> &[FundamentalObservation] {
        &self.observations
    }
}

fn fundamental_sort_key(
    observation: &FundamentalObservation,
) -> (u64, &str, i32, TimestampNs, u32) {
    (
        observation.instrument_id,
        &observation.field_id,
        observation.period_end,
        observation.available_at,
        observation.revision_seq,
    )
}

fn validate_fundamental_revisions(observations: &[FundamentalObservation]) -> Result<(), PitError> {
    let mut groups = BTreeMap::<(u64, &str, i32), Vec<&FundamentalObservation>>::new();
    for observation in observations {
        groups
            .entry((
                observation.instrument_id,
                &observation.field_id,
                observation.period_end,
            ))
            .or_default()
            .push(observation);
    }
    for ((instrument_id, field_id, period_end), mut revisions) in groups {
        revisions.sort_by_key(|observation| observation.revision_seq);
        for pair in revisions.windows(2) {
            if pair[0].revision_seq == pair[1].revision_seq {
                return Err(PitError::DuplicateFundamentalRevision {
                    instrument_id,
                    field_id: field_id.to_owned(),
                    period_end,
                    revision_seq: pair[0].revision_seq,
                });
            }
            if pair[0].available_at > pair[1].available_at {
                return Err(PitError::RevisionAvailabilityRegressed {
                    instrument_id,
                    field_id: field_id.to_owned(),
                    period_end,
                });
            }
        }
    }
    Ok(())
}

fn validate_decision_time(
    observation_time: TimestampNs,
    decision_time: TimestampNs,
) -> Result<(), PitError> {
    if decision_time < observation_time {
        return Err(PitError::DecisionBeforeObservation {
            observation_time,
            decision_time,
        });
    }
    Ok(())
}

fn validate_interval(
    effective_from: TimestampNs,
    effective_to: Option<TimestampNs>,
    entity: &'static str,
) -> Result<(), PitError> {
    if effective_to.is_some_and(|end| end <= effective_from) {
        return Err(PitError::InvalidEffectiveInterval(entity));
    }
    Ok(())
}

fn active_at(
    effective_from: TimestampNs,
    effective_to: Option<TimestampNs>,
    observation_time: TimestampNs,
) -> bool {
    effective_from <= observation_time && effective_to.is_none_or(|end| observation_time < end)
}

fn intervals_overlap(
    left_from: TimestampNs,
    left_to: Option<TimestampNs>,
    right_from: TimestampNs,
    right_to: Option<TimestampNs>,
) -> bool {
    left_to.is_none_or(|end| right_from < end) && right_to.is_none_or(|end| left_from < end)
}

fn utc_date32(timestamp: TimestampNs) -> Result<i32, PitError> {
    i32::try_from(timestamp.unix_nanos().div_euclid(NANOS_PER_DAY))
        .map_err(|_| PitError::DateOutOfRange(timestamp))
}

/// Point-in-time index or join failure.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum PitError {
    #[error("decision time {decision_time} precedes observation time {observation_time}")]
    DecisionBeforeObservation {
        observation_time: TimestampNs,
        decision_time: TimestampNs,
    },
    #[error("invalid effective interval for {0}")]
    InvalidEffectiveInterval(&'static str),
    #[error("listing date is after delisting date for instrument {0}")]
    InvalidListingInterval(u64),
    #[error("overlapping symbol mapping for {venue}:{symbol}")]
    OverlappingSymbolMapping { venue: String, symbol: String },
    #[error("overlapping effective versions for instrument {0}")]
    OverlappingInstrumentVersion(u64),
    #[error("overlapping membership for universe {universe_id}, instrument {instrument_id}")]
    OverlappingUniverseMembership {
        universe_id: String,
        instrument_id: u64,
    },
    #[error("fundamental period_start is after period_end")]
    InvalidFundamentalPeriod,
    #[error("fundamental decimal and text values cannot both be set")]
    ConflictingFundamentalValues,
    #[error("fundamental announced_at is after available_at")]
    AnnouncementAfterAvailability,
    #[error(
        "duplicate fundamental revision {revision_seq} for {instrument_id}:{field_id}:{period_end}"
    )]
    DuplicateFundamentalRevision {
        instrument_id: u64,
        field_id: String,
        period_end: i32,
        revision_seq: u32,
    },
    #[error("revision availability regressed for {instrument_id}:{field_id}:{period_end}")]
    RevisionAvailabilityRegressed {
        instrument_id: u64,
        field_id: String,
        period_end: i32,
    },
    #[error("multiple right rows share the winning point-in-time version tuple")]
    AmbiguousVersion,
    #[error("timestamp {0} cannot be represented as Arrow Date32")]
    DateOutOfRange(TimestampNs),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn timestamp(value: &str) -> TimestampNs {
        TimestampNs::parse(value).unwrap()
    }

    fn instrument(
        instrument_id: u64,
        symbol: &str,
        valid_from: &str,
        valid_to: Option<&str>,
    ) -> InstrumentRecord {
        InstrumentRecord {
            instrument_id,
            venue: "XSHG".to_owned(),
            symbol: symbol.to_owned(),
            valid_from: timestamp(valid_from),
            valid_to: valid_to.map(timestamp),
            instrument_type: "equity".to_owned(),
            currency: "CNY".to_owned(),
            listing_date: None,
            delisting_date: None,
            price_scale: 4,
            quantity_scale: 0,
            lot_size_units: 100,
            tick_table_ref: "tick:xshg-equity@1".to_owned(),
            available_at: timestamp("2025-12-31T00:00:00Z"),
        }
    }

    #[test]
    fn symbol_effective_intervals_and_delisting_boundaries_are_enforced() {
        let first = instrument(
            1,
            "OLD",
            "2026-01-01T00:00:00Z",
            Some("2026-01-02T00:00:00Z"),
        );
        let mut second = instrument(1, "NEW", "2026-01-02T00:00:00Z", None);
        second.delisting_date = Some(utc_date32(timestamp("2026-01-03T00:00:00Z")).unwrap());
        let index = InstrumentMasterIndex::new(vec![second, first]).unwrap();

        assert!(
            index
                .resolve_symbol(
                    "XSHG",
                    "OLD",
                    timestamp("2026-01-01T12:00:00Z"),
                    timestamp("2026-01-01T12:00:00Z"),
                )
                .unwrap()
                .is_some()
        );
        assert!(
            index
                .resolve_symbol(
                    "XSHG",
                    "OLD",
                    timestamp("2026-01-02T00:00:00Z"),
                    timestamp("2026-01-02T00:00:00Z"),
                )
                .unwrap()
                .is_none()
        );
        assert!(
            index
                .resolve_symbol(
                    "XSHG",
                    "NEW",
                    timestamp("2026-01-03T12:00:00Z"),
                    timestamp("2026-01-03T12:00:00Z"),
                )
                .unwrap()
                .is_some()
        );
        assert!(
            index
                .resolve_symbol(
                    "XSHG",
                    "NEW",
                    timestamp("2026-01-04T00:00:00Z"),
                    timestamp("2026-01-04T00:00:00Z"),
                )
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn overlapping_symbol_mappings_are_rejected() {
        let left = instrument(1, "600000", "2026-01-01T00:00:00Z", None);
        let right = instrument(2, "600000", "2026-01-02T00:00:00Z", None);
        assert!(matches!(
            InstrumentMasterIndex::new(vec![left, right]),
            Err(PitError::OverlappingSymbolMapping { .. })
        ));
    }

    #[test]
    fn universe_membership_is_hidden_until_available() {
        let index = UniverseIndex::new(vec![UniverseMembershipRecord {
            universe_id: "csi300".to_owned(),
            instrument_id: 1,
            effective_from: timestamp("2026-01-01T00:00:00Z"),
            effective_to: None,
            available_at: timestamp("2026-01-01T09:00:00Z"),
            membership_reason: "rebalance".to_owned(),
            weight_decimal: Some(10_000_000_000),
            quality_flags: 0,
        }])
        .unwrap();
        let observation = timestamp("2026-01-01T08:00:00Z");
        assert!(
            index
                .members_at("csi300", observation, observation)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            index
                .members_at("csi300", observation, timestamp("2026-01-01T09:00:00Z"))
                .unwrap()
                .len(),
            1
        );
    }

    fn fundamental(revision_seq: u32, available_at: &str, value: i128) -> FundamentalObservation {
        FundamentalObservation {
            instrument_id: 1,
            field_id: "roe".to_owned(),
            period_start: Some(20_000),
            period_end: 20_100,
            fiscal_period: "FY".to_owned(),
            announced_at: timestamp("2026-01-01T08:00:00Z"),
            available_at: timestamp(available_at),
            revision_seq,
            value_decimal: Some(value),
            value_text: None,
            currency: None,
            unit: "ratio".to_owned(),
            source_id: "golden".to_owned(),
            quality_flags: 0,
        }
    }

    #[test]
    fn fundamental_revision_does_not_backfill_before_its_availability() {
        let store = FundamentalStore::new(vec![
            fundamental(2, "2026-01-03T08:00:00Z", 2),
            fundamental(1, "2026-01-02T08:00:00Z", 1),
        ])
        .unwrap();
        let observation = timestamp("2026-01-01T08:00:00Z");
        assert_eq!(
            store
                .revision_at(
                    1,
                    "roe",
                    20_100,
                    observation,
                    timestamp("2026-01-02T08:00:00Z"),
                )
                .unwrap()
                .unwrap()
                .revision_seq,
            1
        );
        assert_eq!(
            store
                .revision_at(
                    1,
                    "roe",
                    20_100,
                    observation,
                    timestamp("2026-01-03T08:00:00Z"),
                )
                .unwrap()
                .unwrap()
                .revision_seq,
            2
        );
    }

    #[test]
    fn asof_join_never_returns_future_or_unavailable_rows() {
        let left = vec![DecisionRow {
            key: 1_u64,
            observation_time: timestamp("2026-01-02T08:00:00Z"),
            decision_time: timestamp("2026-01-02T09:00:00Z"),
            value: "bar",
        }];
        let right = vec![
            VersionedRow {
                key: 1,
                effective_at: timestamp("2026-01-03T00:00:00Z"),
                available_at: timestamp("2026-01-01T00:00:00Z"),
                revision_seq: 1,
                value: "future",
            },
            VersionedRow {
                key: 1,
                effective_at: timestamp("2026-01-01T00:00:00Z"),
                available_at: timestamp("2026-01-02T10:00:00Z"),
                revision_seq: 2,
                value: "unavailable",
            },
            VersionedRow {
                key: 1,
                effective_at: timestamp("2026-01-01T00:00:00Z"),
                available_at: timestamp("2026-01-02T08:30:00Z"),
                revision_seq: 1,
                value: "eligible",
            },
        ];
        let joined = point_in_time_asof_join(&left, &right).unwrap();
        assert_eq!(joined[0].right.as_ref().unwrap().value, "eligible");
    }

    #[test]
    fn decision_before_observation_is_rejected() {
        let left = vec![DecisionRow {
            key: 1_u64,
            observation_time: timestamp("2026-01-02T09:00:00Z"),
            decision_time: timestamp("2026-01-02T08:00:00Z"),
            value: (),
        }];
        assert!(matches!(
            point_in_time_asof_join::<_, _, ()>(&left, &[]),
            Err(PitError::DecisionBeforeObservation { .. })
        ));
    }
}
