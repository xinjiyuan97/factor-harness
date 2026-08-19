use std::collections::{BTreeMap, BTreeSet};

use fh_types::{CanonicalJsonError, ContentHash, TimestampNs, hash_canonical_json};
use serde::{Deserialize, Serialize};
use thiserror::Error;

const CONFIDENCE_SCALE: u32 = 1_000_000;

/// Stable top-level domains for externally published information events.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InformationDomain {
    News,
    Policy,
}

impl InformationDomain {
    /// Returns the stable wire value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::News => "news",
            Self::Policy => "policy",
        }
    }
}

/// Knowledge-time lifecycle of one provider event identity.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InformationEventStatus {
    Published,
    Corrected,
    Retracted,
}

/// One immutable revision of a news or policy event.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct InformationEvent {
    pub domain: InformationDomain,
    pub event_id: String,
    pub revision_seq: u32,
    pub source_id: String,
    pub source_record_id: String,
    pub published_at: TimestampNs,
    pub received_at: TimestampNs,
    pub available_at: TimestampNs,
    pub effective_from: Option<TimestampNs>,
    pub effective_to: Option<TimestampNs>,
    pub status: InformationEventStatus,
    pub category: String,
    pub language: Option<String>,
    pub jurisdiction: Option<String>,
    pub authority: Option<String>,
    pub headline: Option<String>,
    pub content_hash: ContentHash,
    pub dedup_cluster_id: String,
    pub quality_flags: u32,
}

/// A versioned entity link produced after an event revision became available.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EventEntityLink {
    pub domain: InformationDomain,
    pub event_id: String,
    pub event_revision_seq: u32,
    pub instrument_id: Option<u64>,
    pub entity_ref: String,
    pub relation: String,
    pub confidence_ppm: u32,
    pub available_at: TimestampNs,
    pub linker_ref: String,
    pub linker_hash: ContentHash,
}

/// A numeric signal extracted from one exact immutable event revision.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EventSignal {
    pub domain: InformationDomain,
    pub event_id: String,
    pub event_revision_seq: u32,
    pub signal_ref: String,
    pub value_f64: f64,
    pub available_at: TimestampNs,
    pub extractor_ref: String,
    pub extractor_hash: ContentHash,
    pub input_content_hash: ContentHash,
    pub quality_flags: u32,
}

/// Validated immutable event facts and their versioned derived records.
#[derive(Clone, Debug)]
pub struct InformationEventStore {
    events: Vec<InformationEvent>,
    links: Vec<EventEntityLink>,
    signals: Vec<EventSignal>,
    content_hash: ContentHash,
}

impl InformationEventStore {
    /// Builds a point-in-time event store and rejects ambiguous or leaking records.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid clocks, broken revision chains, unknown event references,
    /// late-derived records represented as early, duplicate derived identities, or non-finite
    /// signal values.
    pub fn new(
        mut events: Vec<InformationEvent>,
        mut links: Vec<EventEntityLink>,
        mut signals: Vec<EventSignal>,
    ) -> Result<Self, InformationError> {
        validate_events(&events)?;
        let event_index = events
            .iter()
            .map(|event| {
                (
                    (event.domain, event.event_id.clone(), event.revision_seq),
                    event,
                )
            })
            .collect::<BTreeMap<_, _>>();
        validate_links(&links, &event_index)?;
        validate_signals(&signals, &event_index)?;

        events.sort_by(|left, right| event_sort_key(left).cmp(&event_sort_key(right)));
        links.sort_by(|left, right| link_sort_key(left).cmp(&link_sort_key(right)));
        signals.sort_by(|left, right| signal_sort_key(left).cmp(&signal_sort_key(right)));
        let content_hash = hash_canonical_json(&(&events, &links, &signals))?;
        Ok(Self {
            events,
            links,
            signals,
            content_hash,
        })
    }

    /// Returns the canonical identity of all sorted event, link, and signal facts.
    #[must_use]
    pub const fn content_hash(&self) -> ContentHash {
        self.content_hash
    }

    /// Returns the latest visible event revisions and their visible derived records.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid time range or zero result limit.
    pub fn query(
        &self,
        request: &EventQuery,
    ) -> Result<Vec<VisibleInformationEvent>, InformationError> {
        request.validate()?;
        let mut latest = BTreeMap::<(InformationDomain, &str), &InformationEvent>::new();
        for event in &self.events {
            if event.available_at > request.decision_time
                || request
                    .published_start
                    .is_some_and(|start| event.published_at < start)
                || request
                    .published_end
                    .is_some_and(|end| event.published_at > end)
                || (!request.domains.is_empty() && !request.domains.contains(&event.domain))
            {
                continue;
            }
            let key = (event.domain, event.event_id.as_str());
            if latest
                .get(&key)
                .is_none_or(|current| current.revision_seq < event.revision_seq)
            {
                latest.insert(key, event);
            }
        }

        let mut visible = latest
            .values()
            .filter(|event| {
                (request.categories.is_empty()
                    || request
                        .categories
                        .iter()
                        .any(|value| value == &event.category))
                    && (request.source_ids.is_empty()
                        || request
                            .source_ids
                            .iter()
                            .any(|value| value == &event.source_id))
            })
            .filter(|event| {
                request.include_retracted || event.status != InformationEventStatus::Retracted
            })
            .filter_map(|event| self.envelope_if_entity_matches(event, request))
            .collect::<Vec<_>>();
        visible.sort_by(|left, right| {
            right
                .event
                .published_at
                .cmp(&left.event.published_at)
                .then_with(|| left.event.domain.cmp(&right.event.domain))
                .then_with(|| left.event.event_id.cmp(&right.event.event_id))
        });
        visible
            .truncate(usize::try_from(request.limit).map_err(|_| InformationError::CountOverflow)?);
        Ok(visible)
    }

    /// Returns an Agent-safe aggregate without raw headline or signal rows.
    ///
    /// # Errors
    ///
    /// Returns the same validation errors as [`Self::query`].
    pub fn summarize(&self, request: &EventQuery) -> Result<EventSummary, InformationError> {
        let visible = self.query(request)?;
        let mut by_domain = BTreeMap::new();
        let mut by_category = BTreeMap::new();
        let mut by_source = BTreeMap::new();
        let mut by_status = BTreeMap::new();
        let mut dedup = BTreeSet::new();
        let mut latest_available_at = None;
        for envelope in &visible {
            increment(&mut by_domain, envelope.event.domain.as_str());
            increment(&mut by_category, &envelope.event.category);
            increment(&mut by_source, &envelope.event.source_id);
            increment(
                &mut by_status,
                match envelope.event.status {
                    InformationEventStatus::Published => "published",
                    InformationEventStatus::Corrected => "corrected",
                    InformationEventStatus::Retracted => "retracted",
                },
            );
            dedup.insert((
                envelope.event.domain,
                envelope.event.dedup_cluster_id.clone(),
            ));
            latest_available_at = Some(
                latest_available_at.map_or(envelope.event.available_at, |current: TimestampNs| {
                    current.max(envelope.event.available_at)
                }),
            );
        }
        Ok(EventSummary {
            decision_time: request.decision_time,
            visible_event_count: u64::try_from(visible.len())
                .map_err(|_| InformationError::CountOverflow)?,
            unique_dedup_cluster_count: u64::try_from(dedup.len())
                .map_err(|_| InformationError::CountOverflow)?,
            by_domain,
            by_category,
            by_source,
            by_status,
            latest_available_at,
        })
    }

    /// Materializes one policy-owned event feature at each decision point.
    ///
    /// Every lookup observes `available_at <= decision_time`; corrections and retractions only
    /// affect points after their own availability. Duplicate syndication clusters are counted once
    /// when requested by the plan.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid plan, invalid decision clock, time arithmetic overflow, or
    /// canonical plan hashing failure.
    pub fn materialize(
        &self,
        plan: &EventFeaturePlan,
        points: &[EventDecisionPoint],
    ) -> Result<Vec<MaterializedEventFeature>, InformationError> {
        plan.validate()?;
        let plan_hash = hash_canonical_json(plan)?;
        points
            .iter()
            .map(|point| self.materialize_point(plan, plan_hash, point))
            .collect()
    }

    fn envelope_if_entity_matches(
        &self,
        event: &InformationEvent,
        request: &EventQuery,
    ) -> Option<VisibleInformationEvent> {
        let links = self
            .links
            .iter()
            .filter(|link| {
                link.domain == event.domain
                    && link.event_id == event.event_id
                    && link.event_revision_seq == event.revision_seq
                    && link.available_at <= request.decision_time
            })
            .cloned()
            .collect::<Vec<_>>();
        let entity_matches = (request.instrument_ids.is_empty() && request.entity_refs.is_empty())
            || links.iter().any(|link| {
                link.instrument_id
                    .is_some_and(|value| request.instrument_ids.contains(&value))
                    || request
                        .entity_refs
                        .iter()
                        .any(|value| value == &link.entity_ref)
            });
        if !entity_matches {
            return None;
        }
        let signals = self
            .signals
            .iter()
            .filter(|signal| {
                signal.domain == event.domain
                    && signal.event_id == event.event_id
                    && signal.event_revision_seq == event.revision_seq
                    && signal.available_at <= request.decision_time
            })
            .cloned()
            .collect();
        Some(VisibleInformationEvent {
            event: event.clone(),
            links,
            signals,
        })
    }

    fn materialize_point(
        &self,
        plan: &EventFeaturePlan,
        plan_hash: ContentHash,
        point: &EventDecisionPoint,
    ) -> Result<MaterializedEventFeature, InformationError> {
        if point.decision_time < point.observation_time {
            return Err(InformationError::DecisionBeforeObservation);
        }
        let start = point
            .observation_time
            .unix_nanos()
            .checked_sub(plan.lookback_ns)
            .ok_or(InformationError::TimeArithmeticOverflow)?;
        let request = EventQuery {
            decision_time: point.decision_time,
            published_start: Some(TimestampNs::from_unix_nanos(start)),
            published_end: Some(point.observation_time),
            domains: plan.domains.clone(),
            categories: plan.categories.clone(),
            source_ids: Vec::new(),
            instrument_ids: vec![point.instrument_id],
            entity_refs: Vec::new(),
            include_retracted: false,
            limit: u32::MAX,
        };
        let visible = self.query(&request)?;
        let mut selected = BTreeMap::<String, SelectedSignal>::new();
        for envelope in &visible {
            if !policy_timing_matches(&envelope.event, plan.policy_timing, point.observation_time) {
                continue;
            }
            let signal = match (&plan.signal_ref, plan.extractor_hash) {
                (Some(signal_ref), Some(extractor_hash)) => {
                    envelope.signals.iter().find(|signal| {
                        signal.signal_ref == *signal_ref && signal.extractor_hash == extractor_hash
                    })
                }
                (None, None) => None,
                _ => return Err(InformationError::InvalidSignalSelector),
            };
            if plan.aggregation != EventAggregation::Count && signal.is_none() {
                continue;
            }
            let entity_available_at = envelope
                .links
                .iter()
                .filter(|link| link.instrument_id == Some(point.instrument_id))
                .map(|link| link.available_at)
                .max()
                .unwrap_or(envelope.event.available_at);
            let source_max_available_at = signal.map_or(entity_available_at, |signal| {
                entity_available_at.max(signal.available_at)
            });
            let candidate = SelectedSignal {
                value: signal.map_or(1.0, |signal| signal.value_f64),
                published_at: envelope.event.published_at,
                source_max_available_at,
                identity: format!(
                    "{}:{}",
                    envelope.event.domain.as_str(),
                    envelope.event.event_id
                ),
            };
            let cluster = if plan.deduplicate {
                format!(
                    "{}:{}",
                    envelope.event.domain.as_str(),
                    envelope.event.dedup_cluster_id
                )
            } else {
                candidate.identity.clone()
            };
            let replace = selected.get(&cluster).is_none_or(|current| {
                (candidate.source_max_available_at, &candidate.identity)
                    < (current.source_max_available_at, &current.identity)
            });
            if replace {
                selected.insert(cluster, candidate);
            }
        }

        let event_count =
            u64::try_from(selected.len()).map_err(|_| InformationError::CountOverflow)?;
        let is_valid = event_count >= u64::from(plan.minimum_events);
        let value_f64 = if is_valid {
            Some(aggregate(plan, point.observation_time, selected.values())?)
        } else {
            None
        };
        let source_max_available_at = selected
            .values()
            .map(|signal| signal.source_max_available_at)
            .max();
        Ok(MaterializedEventFeature {
            feature_ref: plan.resource_ref.clone(),
            feature_plan_hash: plan_hash,
            instrument_id: point.instrument_id,
            event_time: point.observation_time,
            available_at: point.decision_time,
            value_f64,
            event_count,
            source_max_available_at,
            is_valid,
            quality_flags: 0,
        })
    }
}

/// Point-in-time event query. Empty filter lists mean no restriction.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EventQuery {
    pub decision_time: TimestampNs,
    pub published_start: Option<TimestampNs>,
    pub published_end: Option<TimestampNs>,
    pub domains: Vec<InformationDomain>,
    pub categories: Vec<String>,
    pub source_ids: Vec<String>,
    pub instrument_ids: Vec<u64>,
    pub entity_refs: Vec<String>,
    pub include_retracted: bool,
    pub limit: u32,
}

impl EventQuery {
    /// Validates query range and result limits.
    ///
    /// # Errors
    ///
    /// Returns an error for a zero limit or inverted publication range.
    pub fn validate(&self) -> Result<(), InformationError> {
        if self.limit == 0 {
            return Err(InformationError::ZeroLimit);
        }
        if self
            .published_start
            .zip(self.published_end)
            .is_some_and(|(start, end)| start > end)
        {
            return Err(InformationError::InvalidPublishedRange);
        }
        Ok(())
    }
}

/// One visible revision with only derived rows available at the same decision time.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct VisibleInformationEvent {
    pub event: InformationEvent,
    pub links: Vec<EventEntityLink>,
    pub signals: Vec<EventSignal>,
}

/// Agent-safe aggregate for one query.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct EventSummary {
    pub decision_time: TimestampNs,
    pub visible_event_count: u64,
    pub unique_dedup_cluster_count: u64,
    pub by_domain: BTreeMap<String, u64>,
    pub by_category: BTreeMap<String, u64>,
    pub by_source: BTreeMap<String, u64>,
    pub by_status: BTreeMap<String, u64>,
    pub latest_available_at: Option<TimestampNs>,
}

/// Stable aggregation semantics for event-to-grid materialization.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EventAggregation {
    Count,
    Sum,
    Mean,
    MaxAbs,
    ExponentialDecay,
}

/// Whether policy events contribute when announced or only while effective.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyEventTiming {
    Announced,
    Effective,
}

/// Immutable policy-owned recipe for converting event signals to a factor input.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EventFeaturePlan {
    pub resource_ref: String,
    pub signal_ref: Option<String>,
    pub extractor_hash: Option<ContentHash>,
    pub domains: Vec<InformationDomain>,
    pub categories: Vec<String>,
    pub policy_timing: PolicyEventTiming,
    pub aggregation: EventAggregation,
    pub lookback_ns: i64,
    pub half_life_ns: Option<i64>,
    pub minimum_events: u32,
    pub deduplicate: bool,
}

impl EventFeaturePlan {
    fn validate(&self) -> Result<(), InformationError> {
        if self.resource_ref.is_empty() || self.lookback_ns <= 0 || self.minimum_events == 0 {
            return Err(InformationError::InvalidFeaturePlan);
        }
        let selector_is_paired = self.signal_ref.is_some() == self.extractor_hash.is_some();
        if !selector_is_paired
            || self.aggregation != EventAggregation::Count && self.signal_ref.is_none()
        {
            return Err(InformationError::InvalidSignalSelector);
        }
        if self.aggregation == EventAggregation::ExponentialDecay {
            if self.half_life_ns.is_none_or(|value| value <= 0) {
                return Err(InformationError::InvalidHalfLife);
            }
        } else if self.half_life_ns.is_some() {
            return Err(InformationError::UnexpectedHalfLife);
        }
        Ok(())
    }
}

/// One factor-grid decision point.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EventDecisionPoint {
    pub instrument_id: u64,
    pub observation_time: TimestampNs,
    pub decision_time: TimestampNs,
}

/// One materialized, PIT-safe numeric event feature.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct MaterializedEventFeature {
    pub feature_ref: String,
    pub feature_plan_hash: ContentHash,
    pub instrument_id: u64,
    pub event_time: TimestampNs,
    pub available_at: TimestampNs,
    pub value_f64: Option<f64>,
    pub event_count: u64,
    pub source_max_available_at: Option<TimestampNs>,
    pub is_valid: bool,
    pub quality_flags: u32,
}

#[derive(Debug)]
struct SelectedSignal {
    value: f64,
    published_at: TimestampNs,
    source_max_available_at: TimestampNs,
    identity: String,
}

fn validate_events(events: &[InformationEvent]) -> Result<(), InformationError> {
    let mut groups = BTreeMap::<(InformationDomain, &str), Vec<&InformationEvent>>::new();
    for event in events {
        if event.event_id.is_empty()
            || event.source_id.is_empty()
            || event.source_record_id.is_empty()
            || event.category.is_empty()
            || event.dedup_cluster_id.is_empty()
        {
            return Err(InformationError::EmptyIdentifier);
        }
        if event.revision_seq == 0 {
            return Err(InformationError::InvalidRevisionSequence);
        }
        if event.published_at > event.received_at || event.received_at > event.available_at {
            return Err(InformationError::InvalidEventClock);
        }
        if event
            .effective_from
            .zip(event.effective_to)
            .is_some_and(|(start, end)| start > end)
        {
            return Err(InformationError::InvalidEffectiveRange);
        }
        groups
            .entry((event.domain, &event.event_id))
            .or_default()
            .push(event);
    }
    for ((domain, event_id), mut revisions) in groups {
        revisions.sort_by_key(|event| event.revision_seq);
        for (index, event) in revisions.iter().enumerate() {
            let expected = u32::try_from(index + 1).map_err(|_| InformationError::CountOverflow)?;
            if event.revision_seq != expected {
                return Err(InformationError::BrokenRevisionChain {
                    domain,
                    event_id: event_id.to_owned(),
                });
            }
            if index == 0 && event.status != InformationEventStatus::Published
                || index > 0 && event.status == InformationEventStatus::Published
            {
                return Err(InformationError::InvalidRevisionStatus {
                    domain,
                    event_id: event_id.to_owned(),
                });
            }
            if let Some(previous) = index.checked_sub(1).map(|value| revisions[value])
                && (previous.available_at >= event.available_at
                    || previous.published_at != event.published_at
                    || previous.dedup_cluster_id != event.dedup_cluster_id
                    || previous.status == InformationEventStatus::Retracted)
            {
                return Err(InformationError::BrokenRevisionChain {
                    domain,
                    event_id: event_id.to_owned(),
                });
            }
        }
    }
    Ok(())
}

fn validate_links(
    links: &[EventEntityLink],
    events: &BTreeMap<(InformationDomain, String, u32), &InformationEvent>,
) -> Result<(), InformationError> {
    let mut identities = BTreeSet::new();
    for link in links {
        if link.entity_ref.is_empty()
            || link.relation.is_empty()
            || link.linker_ref.is_empty()
            || link.confidence_ppm > CONFIDENCE_SCALE
        {
            return Err(InformationError::InvalidEntityLink);
        }
        let key = (link.domain, link.event_id.clone(), link.event_revision_seq);
        let event = events
            .get(&key)
            .ok_or_else(|| InformationError::UnknownEventRevision {
                domain: link.domain,
                event_id: link.event_id.clone(),
                revision_seq: link.event_revision_seq,
            })?;
        if link.available_at < event.available_at {
            return Err(InformationError::DerivedBeforeEvent);
        }
        if !identities.insert((
            key,
            link.instrument_id,
            link.entity_ref.as_str(),
            link.relation.as_str(),
            link.linker_hash,
        )) {
            return Err(InformationError::DuplicateEntityLink);
        }
    }
    Ok(())
}

fn validate_signals(
    signals: &[EventSignal],
    events: &BTreeMap<(InformationDomain, String, u32), &InformationEvent>,
) -> Result<(), InformationError> {
    let mut identities = BTreeSet::new();
    for signal in signals {
        if signal.signal_ref.is_empty()
            || signal.extractor_ref.is_empty()
            || !signal.value_f64.is_finite()
        {
            return Err(InformationError::InvalidSignal);
        }
        let key = (
            signal.domain,
            signal.event_id.clone(),
            signal.event_revision_seq,
        );
        let event = events
            .get(&key)
            .ok_or_else(|| InformationError::UnknownEventRevision {
                domain: signal.domain,
                event_id: signal.event_id.clone(),
                revision_seq: signal.event_revision_seq,
            })?;
        if signal.available_at < event.available_at {
            return Err(InformationError::DerivedBeforeEvent);
        }
        if signal.input_content_hash != event.content_hash {
            return Err(InformationError::SignalInputHashMismatch);
        }
        if !identities.insert((key, signal.signal_ref.as_str(), signal.extractor_hash)) {
            return Err(InformationError::DuplicateSignal);
        }
    }
    Ok(())
}

fn aggregate<'a>(
    plan: &EventFeaturePlan,
    observation_time: TimestampNs,
    selected: impl Iterator<Item = &'a SelectedSignal>,
) -> Result<f64, InformationError> {
    let values = selected.collect::<Vec<_>>();
    let value = match plan.aggregation {
        EventAggregation::Count => {
            f64::from(u32::try_from(values.len()).map_err(|_| InformationError::CountOverflow)?)
        }
        EventAggregation::Sum => values.iter().map(|signal| signal.value).sum(),
        EventAggregation::Mean => {
            let sum = values.iter().map(|signal| signal.value).sum::<f64>();
            sum / f64::from(
                u32::try_from(values.len()).map_err(|_| InformationError::CountOverflow)?,
            )
        }
        EventAggregation::MaxAbs => values
            .iter()
            .map(|signal| signal.value)
            .reduce(|left, right| {
                if right.abs() > left.abs() {
                    right
                } else {
                    left
                }
            })
            .ok_or(InformationError::InvalidFeaturePlan)?,
        EventAggregation::ExponentialDecay => {
            let half_life = plan.half_life_ns.ok_or(InformationError::InvalidHalfLife)?;
            let half_life = std::time::Duration::from_nanos(
                u64::try_from(half_life).map_err(|_| InformationError::InvalidHalfLife)?,
            )
            .as_secs_f64();
            values
                .iter()
                .map(|signal| {
                    let age = observation_time.unix_nanos() - signal.published_at.unix_nanos();
                    let age = std::time::Duration::from_nanos(u64::try_from(age).unwrap_or(0))
                        .as_secs_f64();
                    signal.value * 0.5_f64.powf(age / half_life)
                })
                .sum()
        }
    };
    if !value.is_finite() {
        return Err(InformationError::NonFiniteAggregate);
    }
    Ok(value)
}

fn event_sort_key(event: &InformationEvent) -> (InformationDomain, &str, u32, TimestampNs) {
    (
        event.domain,
        &event.event_id,
        event.revision_seq,
        event.available_at,
    )
}

fn link_sort_key(link: &EventEntityLink) -> (InformationDomain, &str, u32, TimestampNs, &str) {
    (
        link.domain,
        &link.event_id,
        link.event_revision_seq,
        link.available_at,
        &link.entity_ref,
    )
}

fn signal_sort_key(signal: &EventSignal) -> (InformationDomain, &str, u32, TimestampNs, &str) {
    (
        signal.domain,
        &signal.event_id,
        signal.event_revision_seq,
        signal.available_at,
        &signal.signal_ref,
    )
}

fn increment(counts: &mut BTreeMap<String, u64>, key: &str) {
    *counts.entry(key.to_owned()).or_default() += 1;
}

fn policy_timing_matches(
    event: &InformationEvent,
    timing: PolicyEventTiming,
    observation_time: TimestampNs,
) -> bool {
    event.domain != InformationDomain::Policy
        || timing == PolicyEventTiming::Announced
        || event.effective_from.is_some_and(|start| {
            start <= observation_time && event.effective_to.is_none_or(|end| observation_time < end)
        })
}

/// Validation or point-in-time materialization failure for information events.
#[derive(Debug, Error)]
pub enum InformationError {
    #[error("information event contains an empty required identifier")]
    EmptyIdentifier,
    #[error("information event revision sequences start at one")]
    InvalidRevisionSequence,
    #[error("event timestamps must satisfy published_at <= received_at <= available_at")]
    InvalidEventClock,
    #[error("event effective_from is later than effective_to")]
    InvalidEffectiveRange,
    #[error("broken revision chain for {domain:?}:{event_id}")]
    BrokenRevisionChain {
        domain: InformationDomain,
        event_id: String,
    },
    #[error("invalid lifecycle status in revision chain for {domain:?}:{event_id}")]
    InvalidRevisionStatus {
        domain: InformationDomain,
        event_id: String,
    },
    #[error("derived row references unknown {domain:?}:{event_id} revision {revision_seq}")]
    UnknownEventRevision {
        domain: InformationDomain,
        event_id: String,
        revision_seq: u32,
    },
    #[error("entity link is invalid")]
    InvalidEntityLink,
    #[error("derived event data is available before its source event")]
    DerivedBeforeEvent,
    #[error("duplicate event entity link identity")]
    DuplicateEntityLink,
    #[error("event signal is empty or non-finite")]
    InvalidSignal,
    #[error("event signal input hash does not match its immutable event revision")]
    SignalInputHashMismatch,
    #[error("duplicate event signal identity")]
    DuplicateSignal,
    #[error("event query limit must be positive")]
    ZeroLimit,
    #[error("event query published_start is later than published_end")]
    InvalidPublishedRange,
    #[error("event feature plan is invalid")]
    InvalidFeaturePlan,
    #[error("event feature signal_ref and extractor_hash must be both present or both absent")]
    InvalidSignalSelector,
    #[error("exponential decay requires a positive half_life_ns")]
    InvalidHalfLife,
    #[error("half_life_ns is only valid for exponential_decay")]
    UnexpectedHalfLife,
    #[error("event feature decision_time is before observation_time")]
    DecisionBeforeObservation,
    #[error("event time arithmetic overflow")]
    TimeArithmeticOverflow,
    #[error("event count cannot be represented")]
    CountOverflow,
    #[error("event feature aggregate is not finite")]
    NonFiniteAggregate,
    #[error("failed to hash event feature plan: {0}")]
    Canonical(#[from] CanonicalJsonError),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn timestamp(value: &str) -> TimestampNs {
        TimestampNs::parse(value).unwrap()
    }

    fn hash(value: &str) -> ContentHash {
        ContentHash::digest(value.as_bytes())
    }

    fn event(
        event_id: &str,
        revision_seq: u32,
        available_at: &str,
        status: InformationEventStatus,
        content: &str,
        cluster: &str,
    ) -> InformationEvent {
        InformationEvent {
            domain: InformationDomain::News,
            event_id: event_id.to_owned(),
            revision_seq,
            source_id: "wire".to_owned(),
            source_record_id: format!("{event_id}-{revision_seq}"),
            published_at: timestamp("2026-08-15T01:00:00Z"),
            received_at: timestamp(available_at),
            available_at: timestamp(available_at),
            effective_from: None,
            effective_to: None,
            status,
            category: "earnings".to_owned(),
            language: Some("zh".to_owned()),
            jurisdiction: Some("CN".to_owned()),
            authority: None,
            headline: Some("headline".to_owned()),
            content_hash: hash(content),
            dedup_cluster_id: cluster.to_owned(),
            quality_flags: 0,
        }
    }

    fn link(event_id: &str, revision: u32, available_at: &str) -> EventEntityLink {
        EventEntityLink {
            domain: InformationDomain::News,
            event_id: event_id.to_owned(),
            event_revision_seq: revision,
            instrument_id: Some(600_000),
            entity_ref: "instrument:600000".to_owned(),
            relation: "subject".to_owned(),
            confidence_ppm: 990_000,
            available_at: timestamp(available_at),
            linker_ref: "entity-linker@1".to_owned(),
            linker_hash: hash("linker"),
        }
    }

    fn signal(
        event_id: &str,
        revision: u32,
        available_at: &str,
        content: &str,
        value: f64,
    ) -> EventSignal {
        EventSignal {
            domain: InformationDomain::News,
            event_id: event_id.to_owned(),
            event_revision_seq: revision,
            signal_ref: "sentiment@1".to_owned(),
            value_f64: value,
            available_at: timestamp(available_at),
            extractor_ref: "sentiment-model@1".to_owned(),
            extractor_hash: hash("extractor"),
            input_content_hash: hash(content),
            quality_flags: 0,
        }
    }

    fn query(decision_time: &str) -> EventQuery {
        EventQuery {
            decision_time: timestamp(decision_time),
            published_start: None,
            published_end: None,
            domains: Vec::new(),
            categories: Vec::new(),
            source_ids: Vec::new(),
            instrument_ids: vec![600_000],
            entity_refs: Vec::new(),
            include_retracted: false,
            limit: 100,
        }
    }

    #[test]
    fn corrections_and_retractions_obey_knowledge_time() {
        let events = vec![
            event(
                "n1",
                1,
                "2026-08-15T01:00:01Z",
                InformationEventStatus::Published,
                "v1",
                "c1",
            ),
            event(
                "n1",
                2,
                "2026-08-15T01:10:00Z",
                InformationEventStatus::Corrected,
                "v2",
                "c1",
            ),
            event(
                "n1",
                3,
                "2026-08-15T01:20:00Z",
                InformationEventStatus::Retracted,
                "v3",
                "c1",
            ),
        ];
        let links = vec![
            link("n1", 1, "2026-08-15T01:00:02Z"),
            link("n1", 2, "2026-08-15T01:10:01Z"),
            link("n1", 3, "2026-08-15T01:20:01Z"),
        ];
        let store = InformationEventStore::new(events, links, Vec::new()).unwrap();
        assert_eq!(
            store.query(&query("2026-08-15T01:05:00Z")).unwrap()[0]
                .event
                .revision_seq,
            1
        );
        assert_eq!(
            store.query(&query("2026-08-15T01:15:00Z")).unwrap()[0]
                .event
                .revision_seq,
            2
        );
        assert!(
            store
                .query(&query("2026-08-15T01:25:00Z"))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn late_entity_link_is_not_backfilled() {
        let store = InformationEventStore::new(
            vec![event(
                "n1",
                1,
                "2026-08-15T01:00:01Z",
                InformationEventStatus::Published,
                "v1",
                "c1",
            )],
            vec![link("n1", 1, "2026-08-15T01:05:00Z")],
            Vec::new(),
        )
        .unwrap();
        assert!(
            store
                .query(&query("2026-08-15T01:04:00Z"))
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.query(&query("2026-08-15T01:06:00Z")).unwrap().len(),
            1
        );
    }

    #[test]
    fn signal_must_bind_exact_event_content() {
        let result = InformationEventStore::new(
            vec![event(
                "n1",
                1,
                "2026-08-15T01:00:01Z",
                InformationEventStatus::Published,
                "v1",
                "c1",
            )],
            vec![link("n1", 1, "2026-08-15T01:00:02Z")],
            vec![signal("n1", 1, "2026-08-15T01:00:03Z", "wrong", 0.7)],
        );
        assert!(matches!(
            result,
            Err(InformationError::SignalInputHashMismatch)
        ));
    }

    #[test]
    fn materialization_deduplicates_syndication_clusters() {
        let events = vec![
            event(
                "n1",
                1,
                "2026-08-15T01:00:01Z",
                InformationEventStatus::Published,
                "v1",
                "cluster",
            ),
            event(
                "n2",
                1,
                "2026-08-15T01:00:02Z",
                InformationEventStatus::Published,
                "v2",
                "cluster",
            ),
        ];
        let store = InformationEventStore::new(
            events,
            vec![
                link("n1", 1, "2026-08-15T01:00:02Z"),
                link("n2", 1, "2026-08-15T01:00:03Z"),
            ],
            vec![
                signal("n1", 1, "2026-08-15T01:00:03Z", "v1", 0.7),
                signal("n2", 1, "2026-08-15T01:00:04Z", "v2", 0.8),
            ],
        )
        .unwrap();
        let plan = EventFeaturePlan {
            resource_ref: "event-feature:sentiment-1h@v1".to_owned(),
            signal_ref: Some("sentiment@1".to_owned()),
            extractor_hash: Some(hash("extractor")),
            domains: vec![InformationDomain::News],
            categories: vec!["earnings".to_owned()],
            policy_timing: PolicyEventTiming::Announced,
            aggregation: EventAggregation::Sum,
            lookback_ns: 3_600_000_000_000,
            half_life_ns: None,
            minimum_events: 1,
            deduplicate: true,
        };
        let result = store
            .materialize(
                &plan,
                &[EventDecisionPoint {
                    instrument_id: 600_000,
                    observation_time: timestamp("2026-08-15T01:30:00Z"),
                    decision_time: timestamp("2026-08-15T01:30:00Z"),
                }],
            )
            .unwrap();
        assert_eq!(result[0].event_count, 1);
        assert_eq!(result[0].value_f64, Some(0.7));
    }

    #[test]
    fn policy_events_share_the_same_pit_query_contract() {
        let mut policy = event(
            "p1",
            1,
            "2026-08-15T02:00:01Z",
            InformationEventStatus::Published,
            "policy",
            "policy-cluster",
        );
        policy.domain = InformationDomain::Policy;
        policy.category = "monetary_policy".to_owned();
        policy.authority = Some("PBOC".to_owned());
        policy.effective_from = Some(timestamp("2026-08-16T00:00:00Z"));
        let mut policy_link = link("p1", 1, "2026-08-15T02:00:02Z");
        policy_link.domain = InformationDomain::Policy;
        let store =
            InformationEventStore::new(vec![policy], vec![policy_link], Vec::new()).unwrap();
        let summary = store.summarize(&query("2026-08-15T02:05:00Z")).unwrap();
        assert_eq!(summary.by_domain.get("policy"), Some(&1));

        let plan = EventFeaturePlan {
            resource_ref: "event-feature:active-policy-count@v1".to_owned(),
            signal_ref: None,
            extractor_hash: None,
            domains: vec![InformationDomain::Policy],
            categories: vec!["monetary_policy".to_owned()],
            policy_timing: PolicyEventTiming::Effective,
            aggregation: EventAggregation::Count,
            lookback_ns: 172_800_000_000_000,
            half_life_ns: None,
            minimum_events: 1,
            deduplicate: true,
        };
        let features = store
            .materialize(
                &plan,
                &[
                    EventDecisionPoint {
                        instrument_id: 600_000,
                        observation_time: timestamp("2026-08-15T02:05:00Z"),
                        decision_time: timestamp("2026-08-15T02:05:00Z"),
                    },
                    EventDecisionPoint {
                        instrument_id: 600_000,
                        observation_time: timestamp("2026-08-16T00:05:00Z"),
                        decision_time: timestamp("2026-08-16T00:05:00Z"),
                    },
                ],
            )
            .unwrap();
        assert_eq!(features[0].event_count, 0);
        assert!(!features[0].is_valid);
        assert_eq!(features[1].value_f64, Some(1.0));
    }
}
