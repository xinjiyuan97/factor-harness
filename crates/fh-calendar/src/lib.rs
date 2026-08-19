//! Exchange calendar and session contracts.

use std::{collections::BTreeMap, fmt, str::FromStr};

use fh_types::TimestampNs;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use thiserror::Error;
use time::{Date, Month};

/// ISO 10383 market identifier code used as a stable venue key.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct VenueId(String);

impl VenueId {
    /// Returns the four-character MIC.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for VenueId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl FromStr for VenueId {
    type Err = CalendarError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.len() != 4
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
        {
            return Err(CalendarError::InvalidVenue(value.to_owned()));
        }
        Ok(Self(value.to_owned()))
    }
}

impl Serialize for VenueId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for VenueId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        String::deserialize(deserializer)?
            .parse()
            .map_err(de::Error::custom)
    }
}

/// A venue-local trading date, distinct from the UTC calendar date.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct TradingDate(Date);

impl TradingDate {
    /// Returns the underlying `time::Date`.
    #[must_use]
    pub const fn as_date(self) -> Date {
        self.0
    }
}

impl fmt::Display for TradingDate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{:04}-{:02}-{:02}",
            self.0.year(),
            u8::from(self.0.month()),
            self.0.day()
        )
    }
}

impl FromStr for TradingDate {
    type Err = CalendarError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let mut parts = value.split('-');
        let year = parts
            .next()
            .and_then(|part| part.parse::<i32>().ok())
            .ok_or_else(|| CalendarError::InvalidTradingDate(value.to_owned()))?;
        let month = parts
            .next()
            .and_then(|part| part.parse::<u8>().ok())
            .and_then(|part| Month::try_from(part).ok())
            .ok_or_else(|| CalendarError::InvalidTradingDate(value.to_owned()))?;
        let day = parts
            .next()
            .and_then(|part| part.parse::<u8>().ok())
            .ok_or_else(|| CalendarError::InvalidTradingDate(value.to_owned()))?;
        if parts.next().is_some() {
            return Err(CalendarError::InvalidTradingDate(value.to_owned()));
        }
        Date::from_calendar_date(year, month, day)
            .map(Self)
            .map_err(|_| CalendarError::InvalidTradingDate(value.to_owned()))
    }
}

impl Serialize for TradingDate {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for TradingDate {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        String::deserialize(deserializer)?
            .parse()
            .map_err(de::Error::custom)
    }
}

/// Exchange session phase with explicit trading semantics.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionPhase {
    PreOpen,
    OpeningAuction,
    Continuous,
    Break,
    ClosingAuction,
    PostClose,
    Halt,
}

/// A half-open exchange session interval `[start_time, end_time)`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TradingSession {
    pub venue: VenueId,
    pub trading_date: TradingDate,
    pub session_id: u32,
    pub phase: SessionPhase,
    pub start_time: TimestampNs,
    pub end_time: TimestampNs,
    pub orders_allowed: bool,
    pub trades_expected: bool,
    pub calendar_version: String,
}

impl TradingSession {
    /// Validates interval and version invariants.
    ///
    /// # Errors
    ///
    /// Returns an error when the interval is empty/backwards or the version is blank.
    pub fn validate(&self) -> Result<(), CalendarError> {
        if self.start_time >= self.end_time {
            return Err(CalendarError::InvalidSessionInterval {
                session_id: self.session_id,
            });
        }
        if self.calendar_version.trim().is_empty() {
            return Err(CalendarError::MissingCalendarVersion);
        }
        Ok(())
    }

    /// Returns true when the timestamp belongs to the half-open session interval.
    #[must_use]
    pub fn contains(&self, timestamp: TimestampNs) -> bool {
        self.start_time <= timestamp && timestamp < self.end_time
    }
}

/// An in-memory, deterministic session calendar for local execution.
#[derive(Debug, Default)]
pub struct TradingCalendar {
    sessions: BTreeMap<(VenueId, TradingDate), Vec<TradingSession>>,
}

impl TradingCalendar {
    /// Inserts a session while preventing duplicate IDs and overlapping intervals.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid, duplicate, or overlapping sessions.
    pub fn insert(&mut self, session: TradingSession) -> Result<(), CalendarError> {
        session.validate()?;
        let key = (session.venue.clone(), session.trading_date);
        let sessions = self.sessions.entry(key).or_default();
        if sessions
            .iter()
            .any(|existing| existing.session_id == session.session_id)
        {
            return Err(CalendarError::DuplicateSessionId(session.session_id));
        }
        if let Some(existing) = sessions.iter().find(|existing| {
            existing.start_time < session.end_time && session.start_time < existing.end_time
        }) {
            return Err(CalendarError::OverlappingSessions {
                first: existing.session_id,
                second: session.session_id,
            });
        }
        sessions.push(session);
        sessions.sort_unstable_by_key(|value| value.start_time);
        Ok(())
    }

    /// Returns all sessions for a venue-local trading date in start-time order.
    #[must_use]
    pub fn sessions(&self, venue: &VenueId, trading_date: TradingDate) -> &[TradingSession] {
        self.sessions
            .get(&(venue.clone(), trading_date))
            .map_or(&[], Vec::as_slice)
    }

    /// Resolves the session containing a timestamp.
    #[must_use]
    pub fn session_at(
        &self,
        venue: &VenueId,
        trading_date: TradingDate,
        timestamp: TimestampNs,
    ) -> Option<&TradingSession> {
        self.sessions(venue, trading_date)
            .iter()
            .find(|session| session.contains(timestamp))
    }
}

/// Invalid calendar contract or state transition.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum CalendarError {
    #[error("invalid venue MIC '{0}'")]
    InvalidVenue(String),
    #[error("invalid trading date '{0}'")]
    InvalidTradingDate(String),
    #[error("session {session_id} must have start_time < end_time")]
    InvalidSessionInterval { session_id: u32 },
    #[error("calendar version must not be empty")]
    MissingCalendarVersion,
    #[error("duplicate session ID {0}")]
    DuplicateSessionId(u32),
    #[error("sessions {first} and {second} overlap")]
    OverlappingSessions { first: u32, second: u32 },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session(id: u32, start: &str, end: &str, phase: SessionPhase) -> TradingSession {
        TradingSession {
            venue: "XSHG".parse().unwrap(),
            trading_date: "2026-08-14".parse().unwrap(),
            session_id: id,
            phase,
            start_time: TimestampNs::parse(start).unwrap(),
            end_time: TimestampNs::parse(end).unwrap(),
            orders_allowed: true,
            trades_expected: true,
            calendar_version: "2026.1".to_owned(),
        }
    }

    #[test]
    fn half_open_session_boundary_is_unambiguous() {
        let session = session(
            1,
            "2026-08-14T01:30:00Z",
            "2026-08-14T03:30:00Z",
            SessionPhase::Continuous,
        );
        assert!(session.contains(TimestampNs::parse("2026-08-14T01:30:00Z").unwrap()));
        assert!(!session.contains(TimestampNs::parse("2026-08-14T03:30:00Z").unwrap()));
    }

    #[test]
    fn calendar_orders_sessions_and_rejects_overlap() {
        let mut calendar = TradingCalendar::default();
        calendar
            .insert(session(
                2,
                "2026-08-14T05:00:00Z",
                "2026-08-14T07:00:00Z",
                SessionPhase::Continuous,
            ))
            .unwrap();
        calendar
            .insert(session(
                1,
                "2026-08-14T01:30:00Z",
                "2026-08-14T03:30:00Z",
                SessionPhase::Continuous,
            ))
            .unwrap();

        let venue = "XSHG".parse().unwrap();
        let date = "2026-08-14".parse().unwrap();
        assert_eq!(calendar.sessions(&venue, date)[0].session_id, 1);
        assert!(matches!(
            calendar.insert(session(
                3,
                "2026-08-14T03:00:00Z",
                "2026-08-14T03:45:00Z",
                SessionPhase::Break,
            )),
            Err(CalendarError::OverlappingSessions { .. })
        ));
    }

    #[test]
    fn trading_date_and_venue_are_strict() {
        assert!("xshg".parse::<VenueId>().is_err());
        assert!("2026-02-30".parse::<TradingDate>().is_err());
        assert_eq!(
            "2026-08-14".parse::<TradingDate>().unwrap().to_string(),
            "2026-08-14"
        );
    }
}
