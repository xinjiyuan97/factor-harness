//! Typed, agent-safe `FactorSpec` contracts and semantic identities.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    str::FromStr,
};

use fh_types::{CanonicalJsonError, ContentHash, hash_canonical_json};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use serde_json::Value;
use thiserror::Error;

/// Current `FactorSpec` wire major/minor.
pub const FACTOR_SPEC_VERSION: &str = "1.0";

/// A non-negative exact duration serialized as canonical nanoseconds.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DurationValue(i64);

impl DurationValue {
    /// Creates an exact non-negative duration.
    ///
    /// # Errors
    ///
    /// Returns an error for negative nanoseconds.
    pub const fn from_nanos(nanos: i64) -> Result<Self, IrError> {
        if nanos < 0 {
            return Err(IrError::NegativeDuration);
        }
        Ok(Self(nanos))
    }

    /// Returns the canonical integer nanoseconds.
    #[must_use]
    pub const fn nanos(self) -> i64 {
        self.0
    }
}

impl FromStr for DurationValue {
    type Err = IrError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let digit_count = value.bytes().take_while(u8::is_ascii_digit).count();
        if digit_count == 0 || digit_count == value.len() {
            return Err(IrError::InvalidDuration(value.to_owned()));
        }
        let amount = value[..digit_count]
            .parse::<i64>()
            .map_err(|_| IrError::InvalidDuration(value.to_owned()))?;
        let unit = &value[digit_count..];
        if amount == 0 && unit != "ns" {
            return Err(IrError::InvalidDuration(value.to_owned()));
        }
        let multiplier = match unit {
            "ns" => 1,
            "us" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            "d" => 86_400_000_000_000,
            _ => return Err(IrError::InvalidDuration(value.to_owned())),
        };
        let nanos = amount
            .checked_mul(multiplier)
            .ok_or_else(|| IrError::InvalidDuration(value.to_owned()))?;
        Self::from_nanos(nanos)
    }
}

impl fmt::Display for DurationValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}ns", self.0)
    }
}

impl Serialize for DurationValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for DurationValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::from_str(&String::deserialize(deserializer)?).map_err(de::Error::custom)
    }
}

/// A validated `namespace:name@version`-style resource reference.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct ResourceRef(String);

impl ResourceRef {
    /// Parses a resource reference with an explicit version.
    ///
    /// # Errors
    ///
    /// Returns an error when the reference has no namespace, name, or version.
    pub fn parse(value: impl Into<String>) -> Result<Self, IrError> {
        let value = value.into();
        let Some((namespace, rest)) = value.split_once(':') else {
            return Err(IrError::InvalidResourceRef(value));
        };
        let Some((name, version)) = rest.rsplit_once('@') else {
            return Err(IrError::InvalidResourceRef(value));
        };
        if namespace.is_empty()
            || name.is_empty()
            || version.is_empty()
            || value.chars().any(char::is_whitespace)
        {
            return Err(IrError::InvalidResourceRef(value));
        }
        Ok(Self(value))
    }

    /// Returns the exact stable reference.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the namespace preceding `:`.
    #[must_use]
    pub fn namespace(&self) -> &str {
        &self.0[..self.0.find(':').unwrap_or(self.0.len())]
    }
}

impl<'de> Deserialize<'de> for ResourceRef {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::parse(String::deserialize(deserializer)?).map_err(de::Error::custom)
    }
}

impl fmt::Display for ResourceRef {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// A version-bound operator identity such as `rolling_mean@1`.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct OperatorId(String);

impl OperatorId {
    /// Parses a version-bound operator identity.
    ///
    /// # Errors
    ///
    /// Returns an error unless the value contains a lowercase name and positive major.
    pub fn parse(value: impl Into<String>) -> Result<Self, IrError> {
        let value = value.into();
        let Some((name, major)) = value.rsplit_once('@') else {
            return Err(IrError::InvalidOperatorId(value));
        };
        let valid_name = !name.is_empty()
            && name.bytes().enumerate().all(|(index, byte)| {
                byte.is_ascii_lowercase() || byte == b'_' || (index > 0 && byte.is_ascii_digit())
            });
        let valid_major = major.parse::<u32>().is_ok_and(|major| major > 0);
        if !valid_name || !valid_major {
            return Err(IrError::InvalidOperatorId(value));
        }
        if name == "lead" {
            return Err(IrError::FutureOperatorForbidden(value));
        }
        Ok(Self(value))
    }

    /// Returns the exact operator ID.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the unversioned operator name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.0[..self.0.rfind('@').unwrap_or(self.0.len())]
    }
}

impl<'de> Deserialize<'de> for OperatorId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::parse(String::deserialize(deserializer)?).map_err(de::Error::custom)
    }
}

impl fmt::Display for OperatorId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Strict `FactorSpec` v1 wire model.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactorSpec {
    pub schema_version: String,
    pub name: String,
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<Origin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hypothesis_ref: Option<String>,
    pub clock: Clock,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub universe_ref: Option<ResourceRef>,
    pub inputs: Vec<InputSpec>,
    #[serde(default)]
    pub parameters: BTreeMap<String, Parameter>,
    pub expression: Expression,
    pub availability: Availability,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub null_policy: Option<NullPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warmup: Option<Warmup>,
    pub output: OutputSpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_limits: Option<ResourceLimits>,
    #[serde(default)]
    pub tags: Vec<String>,
}

impl FactorSpec {
    /// Parses and validates a strict `FactorSpec` JSON document.
    ///
    /// # Errors
    ///
    /// Returns an error for malformed JSON, unknown fields, invalid identities, duplicate
    /// IDs, dangling edges, cycles, label inputs, or incompatible availability settings.
    pub fn parse_json(source: &str) -> Result<Self, IrError> {
        let spec: Self = serde_json::from_str(source)?;
        spec.validate()?;
        Ok(spec)
    }

    /// Validates graph, identity, input, and safety invariants.
    ///
    /// # Errors
    ///
    /// Returns a precise contract error when an invariant is violated.
    pub fn validate(&self) -> Result<(), IrError> {
        if self.schema_version != FACTOR_SPEC_VERSION {
            return Err(IrError::UnsupportedSpecVersion(self.schema_version.clone()));
        }
        validate_identifier(&self.name, "factor name")?;
        validate_namespace(&self.namespace)?;
        if self.inputs.is_empty() {
            return Err(IrError::MissingInputs);
        }
        let mut aliases = BTreeSet::new();
        for input in &self.inputs {
            validate_identifier(&input.alias, "input alias")?;
            if !aliases.insert(input.alias.as_str()) {
                return Err(IrError::DuplicateInputAlias(input.alias.clone()));
            }
            if input.dataset_ref.namespace() == "label" {
                return Err(IrError::LabelInputForbidden(input.dataset_ref.to_string()));
            }
            if input.fields.is_empty() {
                return Err(IrError::MissingInputFields(input.alias.clone()));
            }
            let mut fields = BTreeSet::new();
            for field in &input.fields {
                validate_identifier(field, "field")?;
                if !fields.insert(field) {
                    return Err(IrError::DuplicateInputField {
                        alias: input.alias.clone(),
                        field: field.clone(),
                    });
                }
            }
        }
        for name in self.parameters.keys() {
            validate_identifier(name, "parameter")?;
        }
        if self.expression.nodes.is_empty() {
            return Err(IrError::MissingNodes);
        }
        let limit = self
            .resource_limits
            .as_ref()
            .and_then(|limits| limits.max_nodes)
            .unwrap_or(1024);
        if self.expression.nodes.len() > limit {
            return Err(IrError::NodeLimitExceeded {
                actual: self.expression.nodes.len(),
                limit,
            });
        }
        validate_graph(&self.expression)?;
        match (
            &self.availability.late_data_policy,
            self.availability.watermark,
        ) {
            (LateDataPolicy::ReorderWithinWatermark, None) => {
                return Err(IrError::MissingWatermark);
            }
            (LateDataPolicy::Reject | LateDataPolicy::Ignore, Some(_)) => {
                return Err(IrError::UnexpectedWatermark);
            }
            _ => {}
        }
        Ok(())
    }

    /// Computes the semantic spec identity after removing research-only annotations and
    /// normalizing unordered collections and exact durations.
    ///
    /// # Errors
    ///
    /// Returns an error if serialization or canonical hashing fails.
    pub fn semantic_hash(&self) -> Result<ContentHash, IrError> {
        let mut value = serde_json::to_value(self)?;
        let Value::Object(object) = &mut value else {
            return Err(IrError::SerializationInvariant);
        };
        for annotation in ["description", "origin", "hypothesis_ref", "tags"] {
            object.remove(annotation);
        }
        if let Some(inputs) = object.get_mut("inputs").and_then(Value::as_array_mut) {
            for input in inputs.iter_mut() {
                if let Some(fields) = input
                    .as_object_mut()
                    .and_then(|input| input.get_mut("fields"))
                    .and_then(Value::as_array_mut)
                {
                    fields.sort_by(|left, right| left.as_str().cmp(&right.as_str()));
                }
            }
            inputs.sort_by(|left, right| {
                left.get("alias")
                    .and_then(Value::as_str)
                    .cmp(&right.get("alias").and_then(Value::as_str))
            });
        }
        if let Some(nodes) = object
            .get_mut("expression")
            .and_then(Value::as_object_mut)
            .and_then(|expression| expression.get_mut("nodes"))
            .and_then(Value::as_array_mut)
        {
            for node in nodes.iter_mut() {
                let commutative = node
                    .get("op")
                    .and_then(Value::as_str)
                    .is_some_and(is_commutative_operator);
                if commutative
                    && let Some(inputs) = node
                        .as_object_mut()
                        .and_then(|node| node.get_mut("inputs"))
                        .and_then(Value::as_array_mut)
                {
                    inputs.sort_by(|left, right| left.as_str().cmp(&right.as_str()));
                }
            }
            nodes.sort_by(|left, right| {
                left.get("id")
                    .and_then(Value::as_str)
                    .cmp(&right.get("id").and_then(Value::as_str))
            });
        }
        hash_canonical_json(&value).map_err(IrError::Canonical)
    }
}

fn is_commutative_operator(operator: &str) -> bool {
    matches!(operator, "add@1" | "mul@1" | "eq@1")
}

fn validate_graph(expression: &Expression) -> Result<(), IrError> {
    let mut nodes = BTreeMap::new();
    for node in &expression.nodes {
        validate_node_id(&node.id)?;
        if nodes.insert(node.id.as_str(), node).is_some() {
            return Err(IrError::DuplicateNodeId(node.id.clone()));
        }
    }
    if !nodes.contains_key(expression.root.as_str()) {
        return Err(IrError::UnknownRoot(expression.root.clone()));
    }
    for node in &expression.nodes {
        for input in &node.inputs {
            if !nodes.contains_key(input.as_str()) {
                return Err(IrError::DanglingNodeInput {
                    node: node.id.clone(),
                    input: input.clone(),
                });
            }
        }
    }
    let mut visiting = BTreeSet::new();
    let mut visited = BTreeSet::new();
    visit_node(
        expression.root.as_str(),
        &nodes,
        &mut visiting,
        &mut visited,
    )?;
    if visited.len() != nodes.len() {
        let unreachable = nodes
            .keys()
            .find(|id| !visited.contains(**id))
            .expect("node count differs")
            .to_string();
        return Err(IrError::UnreachableNode(unreachable));
    }
    Ok(())
}

fn visit_node<'a>(
    id: &'a str,
    nodes: &BTreeMap<&'a str, &'a NodeSpec>,
    visiting: &mut BTreeSet<&'a str>,
    visited: &mut BTreeSet<&'a str>,
) -> Result<(), IrError> {
    if visited.contains(id) {
        return Ok(());
    }
    if !visiting.insert(id) {
        return Err(IrError::GraphCycle(id.to_owned()));
    }
    for input in &nodes[id].inputs {
        visit_node(input, nodes, visiting, visited)?;
    }
    visiting.remove(id);
    visited.insert(id);
    Ok(())
}

fn validate_identifier(value: &str, kind: &'static str) -> Result<(), IrError> {
    let valid = !value.is_empty()
        && value.len() <= 128
        && value.bytes().enumerate().all(|(index, byte)| {
            byte.is_ascii_lowercase() || byte == b'_' || (index > 0 && byte.is_ascii_digit())
        });
    if !valid {
        return Err(IrError::InvalidIdentifier {
            kind,
            value: value.to_owned(),
        });
    }
    Ok(())
}

fn validate_namespace(value: &str) -> Result<(), IrError> {
    let valid = !value.is_empty()
        && value.len() <= 128
        && value.bytes().enumerate().all(|(index, byte)| {
            byte.is_ascii_lowercase()
                || matches!(byte, b'_' | b'.' | b'-')
                || (index > 0 && byte.is_ascii_digit())
        });
    if !valid {
        return Err(IrError::InvalidIdentifier {
            kind: "namespace",
            value: value.to_owned(),
        });
    }
    Ok(())
}

fn validate_node_id(value: &str) -> Result<(), IrError> {
    let valid = !value.is_empty()
        && value.len() <= 64
        && value.bytes().enumerate().all(|(index, byte)| {
            byte.is_ascii_alphabetic()
                || byte == b'_'
                || byte == b'-'
                || (index > 0 && byte.is_ascii_digit())
        });
    if !valid {
        return Err(IrError::InvalidIdentifier {
            kind: "node ID",
            value: value.to_owned(),
        });
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Origin {
    pub kind: OriginKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub research_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OriginKind {
    Human,
    Agent,
    Import,
    Optimizer,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Clock {
    Bar {
        interval: DurationValue,
        phase: BarPhase,
    },
    Event {
        event_types: Vec<EventType>,
        emit: EmitPolicy,
    },
    Sample {
        sample_kind: SampleKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        threshold: Option<f64>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarPhase {
    Start,
    End,
    Open,
    Close,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventType {
    Trade,
    Quote,
    BookDelta,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmitPolicy {
    pub kind: EmitKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub every: Option<DurationValue>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EmitKind {
    EachEvent,
    Interval,
    Signal,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SampleKind {
    Time,
    EventCount,
    Volume,
    Dollar,
    Imbalance,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputSpec {
    pub alias: String,
    pub dataset_ref: ResourceRef,
    pub fields: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum Parameter {
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    Duration(DurationValue),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Expression {
    pub root: String,
    pub nodes: Vec<NodeSpec>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeSpec {
    pub id: String,
    #[serde(rename = "op")]
    pub operator: OperatorId,
    #[serde(default)]
    pub inputs: Vec<String>,
    #[serde(default)]
    pub args: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Availability {
    pub decision_delay: DurationValue,
    pub late_data_policy: LateDataPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watermark: Option<DurationValue>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LateDataPolicy {
    Reject,
    Ignore,
    ReorderWithinWatermark,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NullPolicy {
    Propagate,
    SkipWindow,
    FillConstant,
    FillForward,
    Reject,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Warmup {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_observations: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_duration: Option<DurationValue>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputSpec {
    pub name: String,
    pub dtype: OutputDtype,
    pub unit: Unit,
    pub domain: Domain,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputDtype {
    Bool,
    Int64,
    Float32,
    Float64,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Unit {
    Price,
    Quantity,
    Currency,
    Return,
    Rate,
    Duration,
    Count,
    Dimensionless,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Domain {
    Global,
    PerInstrument,
    CrossSection,
    PerVenue,
    PerChannel,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_nodes: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_state_bytes_per_instrument: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lookback_ns: Option<u64>,
}

/// `FactorSpec` parse, validation, or identity failure.
#[derive(Debug, Error)]
pub enum IrError {
    #[error("invalid FactorSpec JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("canonical FactorSpec hashing failed: {0}")]
    Canonical(#[from] CanonicalJsonError),
    #[error("FactorSpec serialization did not produce a JSON object")]
    SerializationInvariant,
    #[error("unsupported FactorSpec version '{0}'")]
    UnsupportedSpecVersion(String),
    #[error("invalid duration '{0}'")]
    InvalidDuration(String),
    #[error("duration cannot be negative")]
    NegativeDuration,
    #[error("invalid resource reference '{0}'")]
    InvalidResourceRef(String),
    #[error("invalid operator ID '{0}'")]
    InvalidOperatorId(String),
    #[error("future operator is forbidden in Factor IR: '{0}'")]
    FutureOperatorForbidden(String),
    #[error("invalid {kind} '{value}'")]
    InvalidIdentifier { kind: &'static str, value: String },
    #[error("FactorSpec requires at least one input")]
    MissingInputs,
    #[error("duplicate input alias '{0}'")]
    DuplicateInputAlias(String),
    #[error("Factor IR cannot reference label dataset '{0}'")]
    LabelInputForbidden(String),
    #[error("input '{0}' requires at least one field")]
    MissingInputFields(String),
    #[error("input '{alias}' contains duplicate field '{field}'")]
    DuplicateInputField { alias: String, field: String },
    #[error("FactorSpec expression requires at least one node")]
    MissingNodes,
    #[error("node count {actual} exceeds limit {limit}")]
    NodeLimitExceeded { actual: usize, limit: usize },
    #[error("duplicate node ID '{0}'")]
    DuplicateNodeId(String),
    #[error("unknown expression root '{0}'")]
    UnknownRoot(String),
    #[error("node '{node}' references unknown input node '{input}'")]
    DanglingNodeInput { node: String, input: String },
    #[error("expression graph contains a cycle at '{0}'")]
    GraphCycle(String),
    #[error("expression contains unreachable node '{0}'")]
    UnreachableNode(String),
    #[error("reorder_within_watermark requires a watermark")]
    MissingWatermark,
    #[error("watermark is only valid with reorder_within_watermark")]
    UnexpectedWatermark,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn minimal_spec(nodes: &str, root: &str) -> String {
        format!(
            r#"{{
                "schema_version":"1.0",
                "name":"factor",
                "namespace":"research.test",
                "clock":{{"kind":"bar","interval":"1d","phase":"close"}},
                "inputs":[{{"alias":"bars","dataset_ref":"dataset:bars_1d@v1","fields":["close_units","event_time"]}}],
                "expression":{{"root":"{root}","nodes":{nodes}}},
                "availability":{{"decision_delay":"0ns","late_data_policy":"reject"}},
                "output":{{"name":"value","dtype":"float64","unit":"price","domain":"per_instrument"}}
            }}"#
        )
    }

    #[test]
    fn durations_normalize_to_nanoseconds() {
        assert_eq!(
            DurationValue::from_str("1d").unwrap().nanos(),
            86_400_000_000_000
        );
        assert_eq!(
            serde_json::to_string(&DurationValue::from_str("1s").unwrap()).unwrap(),
            "\"1000000000ns\""
        );
        assert!(DurationValue::from_str("0s").is_err());
    }

    #[test]
    fn equivalent_collection_order_has_one_semantic_hash() {
        let left = FactorSpec::parse_json(&minimal_spec(
            r#"[
                {"id":"a","op":"input@1","args":{"source":"bars","field":"close_units"}},
                {"id":"b","op":"input@1","args":{"source":"bars","field":"event_time"}},
                {"id":"sum","op":"add@1","inputs":["a","b"]}
            ]"#,
            "sum",
        ))
        .unwrap();
        let right = FactorSpec::parse_json(&minimal_spec(
            r#"[
                {"id":"sum","op":"add@1","inputs":["b","a"]},
                {"id":"b","op":"input@1","args":{"field":"event_time","source":"bars"}},
                {"id":"a","op":"input@1","args":{"field":"close_units","source":"bars"}}
            ]"#,
            "sum",
        ))
        .unwrap();
        assert_eq!(
            left.semantic_hash().unwrap(),
            right.semantic_hash().unwrap()
        );
    }

    #[test]
    fn cycles_and_future_operators_are_rejected() {
        assert!(
            FactorSpec::parse_json(&minimal_spec(
                r#"[{"id":"a","op":"add@1","inputs":["a"]}]"#,
                "a",
            ))
            .is_err()
        );
        assert!(
            FactorSpec::parse_json(&minimal_spec(r#"[{"id":"a","op":"lead@1"}]"#, "a",)).is_err()
        );
    }
}
