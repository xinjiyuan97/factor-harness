//! Versioned built-in factor operator contracts and type inference.

use std::collections::BTreeMap;

use fh_ir::{Clock, Domain, DurationValue, Unit};
use fh_types::{CanonicalJsonError, ContentHash, hash_canonical_json};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

/// Scalar storage type tracked by typed Factor IR.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScalarType {
    Bool,
    Int32,
    Int64,
    UInt32,
    UInt64,
    Float32,
    Float64,
    FixedI64 { scale: u8 },
    Decimal128 { precision: u8, scale: i8 },
    TimestampNsUtc,
    Date32,
    Category,
    Utf8,
}

/// Logical value shape.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Shape {
    Scalar,
    Series,
}

/// Clock family used for compatibility checks.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClockKind {
    Bar,
    Event,
    Sample,
}

impl From<&Clock> for ClockKind {
    fn from(clock: &Clock) -> Self {
        match clock {
            Clock::Bar { .. } => Self::Bar,
            Clock::Event { .. } => Self::Event,
            Clock::Sample { .. } => Self::Sample,
        }
    }
}

/// Fully inferred factor value type.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ValueType {
    pub scalar: ScalarType,
    pub shape: Shape,
    pub domain: Domain,
    pub clock: ClockKind,
    pub unit: Unit,
}

impl ValueType {
    /// Returns whether arithmetic kernels can consume the scalar.
    #[must_use]
    pub const fn is_numeric(&self) -> bool {
        matches!(
            self.scalar,
            ScalarType::Int32
                | ScalarType::Int64
                | ScalarType::UInt32
                | ScalarType::UInt64
                | ScalarType::Float32
                | ScalarType::Float64
                | ScalarType::FixedI64 { .. }
                | ScalarType::Decimal128 { .. }
        )
    }
}

/// Static batch/stream implementation availability.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SupportLevel {
    Native,
    Unsupported,
}

/// Numeric conformance contract between batch and stream kernels.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NumericTolerance {
    Exact,
    Tolerant { absolute: f64, relative: f64 },
}

/// Inference rule associated with an operator descriptor.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TypeRule {
    Input,
    SameNumeric,
    Multiply,
    Divide,
    UnaryNumeric,
    DimensionlessUnary,
    Compare,
    Where,
    IsNull,
    Lag,
    Return,
    RollingSame,
    RollingFloat,
    Zscore,
    Correlation,
    CrossSectionRank,
    CrossSectionPreserve,
    GroupDemean,
    Neutralize,
    Count,
    PricePair,
    Vwap,
    Turnover,
    Passthrough,
}

/// Immutable built-in operator metadata.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OperatorDescriptor {
    pub id: String,
    pub type_rule: TypeRule,
    pub min_inputs: usize,
    pub max_inputs: usize,
    pub deterministic: bool,
    pub processing_delay_ns: i64,
    pub state_bytes_per_observation: u64,
    pub batch_support: SupportLevel,
    pub stream_support: SupportLevel,
    pub numeric_tolerance: NumericTolerance,
    pub commutative: bool,
}

/// History and bounded state inferred for one operator node.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct HistoryRequirement {
    pub observations: u64,
    pub duration_ns: u64,
    pub state_bytes: u64,
}

impl HistoryRequirement {
    /// Takes the component-wise maximum needed across paths.
    #[must_use]
    pub fn combine(self, other: Self) -> Self {
        Self {
            observations: self.observations.max(other.observations),
            duration_ns: self.duration_ns.max(other.duration_ns),
            state_bytes: self.state_bytes.max(other.state_bytes),
        }
    }
}

/// Type and resource inference result for one operator node.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OperatorInference {
    pub output: ValueType,
    pub local_history: HistoryRequirement,
    pub processing_delay_ns: i64,
}

/// Deterministic registry of all operators available to an Agent.
#[derive(Clone, Debug)]
pub struct OperatorRegistry {
    descriptors: BTreeMap<String, OperatorDescriptor>,
    fingerprint: ContentHash,
}

impl OperatorRegistry {
    /// Creates the P0 built-in registry.
    ///
    /// # Errors
    ///
    /// Returns an error only if canonical descriptor hashing fails.
    pub fn builtins() -> Result<Self, OperatorError> {
        let descriptors = builtin_descriptors()
            .into_iter()
            .map(|descriptor| (descriptor.id.clone(), descriptor))
            .collect::<BTreeMap<_, _>>();
        let fingerprint = hash_canonical_json(&descriptors)?;
        Ok(Self {
            descriptors,
            fingerprint,
        })
    }

    /// Returns the registry content identity.
    #[must_use]
    pub const fn fingerprint(&self) -> ContentHash {
        self.fingerprint
    }

    /// Resolves an exact operator ID.
    #[must_use]
    pub fn get(&self, id: &str) -> Option<&OperatorDescriptor> {
        self.descriptors.get(id)
    }

    /// Iterates descriptors in stable ID order.
    pub fn iter(&self) -> impl Iterator<Item = &OperatorDescriptor> {
        self.descriptors.values()
    }

    /// Applies a descriptor's type and history rules.
    ///
    /// # Errors
    ///
    /// Returns an error for an unknown operator, invalid arity, incompatible type/unit/
    /// domain/clock, or invalid history argument.
    pub fn infer(
        &self,
        id: &str,
        inputs: &[ValueType],
        args: &BTreeMap<String, Value>,
        has_universe: bool,
    ) -> Result<OperatorInference, OperatorError> {
        let descriptor = self
            .get(id)
            .ok_or_else(|| OperatorError::UnknownOperator(id.to_owned()))?;
        if !(descriptor.min_inputs..=descriptor.max_inputs).contains(&inputs.len()) {
            return Err(OperatorError::InvalidArity {
                operator: id.to_owned(),
                actual: inputs.len(),
                minimum: descriptor.min_inputs,
                maximum: descriptor.max_inputs,
            });
        }
        let output = infer_type(descriptor.type_rule, inputs, has_universe)?;
        let local_history = infer_history(descriptor, args)?;
        Ok(OperatorInference {
            output,
            local_history,
            processing_delay_ns: descriptor.processing_delay_ns,
        })
    }
}

fn builtin_descriptors() -> Vec<OperatorDescriptor> {
    use TypeRule::{
        Compare, Correlation, Count, CrossSectionPreserve, CrossSectionRank, DimensionlessUnary,
        Divide, GroupDemean, Input, IsNull, Lag, Multiply, Neutralize, Passthrough, PricePair,
        Return, RollingFloat, RollingSame, SameNumeric, Turnover, UnaryNumeric, Vwap, Where,
        Zscore,
    };
    vec![
        descriptor("input@1", Input, 0, 0, false, 0),
        descriptor("add@1", SameNumeric, 2, 2, true, 0),
        descriptor("sub@1", SameNumeric, 2, 2, false, 0),
        descriptor("mul@1", Multiply, 2, 2, true, 0),
        descriptor("div@1", Divide, 2, 2, false, 0),
        descriptor("safe_div@1", Divide, 2, 2, false, 0),
        descriptor("negate@1", UnaryNumeric, 1, 1, false, 0),
        descriptor("abs@1", UnaryNumeric, 1, 1, false, 0),
        descriptor("log@1", DimensionlessUnary, 1, 1, false, 0),
        descriptor("exp@1", DimensionlessUnary, 1, 1, false, 0),
        descriptor("pow@1", DimensionlessUnary, 1, 2, false, 0),
        descriptor("gt@1", Compare, 2, 2, false, 0),
        descriptor("ge@1", Compare, 2, 2, false, 0),
        descriptor("lt@1", Compare, 2, 2, false, 0),
        descriptor("le@1", Compare, 2, 2, false, 0),
        descriptor("eq@1", Compare, 2, 2, true, 0),
        descriptor("where@1", Where, 3, 3, false, 0),
        descriptor("clip@1", SameNumeric, 3, 3, false, 0),
        exact_descriptor("is_null@1", IsNull, 1, 1, false, 0),
        descriptor("coalesce@1", SameNumeric, 2, 16, false, 0),
        exact_descriptor("lag@1", Lag, 1, 1, false, 8),
        descriptor("diff@1", Lag, 1, 1, false, 8),
        descriptor("return@1", Return, 1, 1, false, 8),
        descriptor("rolling_sum@1", RollingSame, 1, 1, false, 8),
        descriptor("rolling_mean@1", RollingFloat, 1, 1, false, 8),
        descriptor("rolling_std@1", RollingFloat, 1, 1, false, 16),
        descriptor("rolling_min@1", RollingSame, 1, 1, false, 8),
        descriptor("rolling_max@1", RollingSame, 1, 1, false, 8),
        descriptor("rolling_corr@1", Correlation, 2, 2, false, 16),
        descriptor("ewm@1", RollingFloat, 1, 1, false, 16),
        descriptor("zscore_ts@1", Zscore, 1, 1, false, 16),
        descriptor("rank_cs@1", CrossSectionRank, 1, 1, false, 0),
        descriptor("zscore_cs@1", CrossSectionRank, 1, 1, false, 0),
        descriptor("winsorize_cs@1", CrossSectionPreserve, 1, 1, false, 0),
        descriptor("group_demean@1", GroupDemean, 2, 2, false, 0),
        descriptor("neutralize_linear@1", Neutralize, 2, 16, false, 0),
        descriptor("resample_bar@1", Passthrough, 1, 1, false, 16),
        descriptor("last@1", Passthrough, 1, 1, false, 8),
        descriptor("first@1", Passthrough, 1, 1, false, 8),
        descriptor("vwap@1", Vwap, 2, 2, false, 24),
        exact_descriptor("count@1", Count, 1, 1, false, 8),
        descriptor("mid@1", PricePair, 2, 2, true, 0),
        descriptor("spread@1", PricePair, 2, 2, false, 0),
        descriptor("log_return@1", Return, 1, 1, false, 8),
        descriptor("turnover@1", Turnover, 2, 2, true, 0),
    ]
}

fn descriptor(
    id: &str,
    type_rule: TypeRule,
    min_inputs: usize,
    max_inputs: usize,
    commutative: bool,
    state_bytes_per_observation: u64,
) -> OperatorDescriptor {
    OperatorDescriptor {
        id: id.to_owned(),
        type_rule,
        min_inputs,
        max_inputs,
        deterministic: true,
        processing_delay_ns: 0,
        state_bytes_per_observation,
        batch_support: SupportLevel::Native,
        // Generic Factor IR kernels currently execute in fh-batch. HFT event-time execution is
        // provided by fh-replay; declaring native support here would promise an absent kernel.
        stream_support: SupportLevel::Unsupported,
        numeric_tolerance: NumericTolerance::Tolerant {
            absolute: 1e-12,
            relative: 1e-9,
        },
        commutative,
    }
}

fn exact_descriptor(
    id: &str,
    type_rule: TypeRule,
    min_inputs: usize,
    max_inputs: usize,
    commutative: bool,
    state_bytes_per_observation: u64,
) -> OperatorDescriptor {
    OperatorDescriptor {
        numeric_tolerance: NumericTolerance::Exact,
        ..descriptor(
            id,
            type_rule,
            min_inputs,
            max_inputs,
            commutative,
            state_bytes_per_observation,
        )
    }
}

#[allow(clippy::too_many_lines)]
fn infer_type(
    rule: TypeRule,
    inputs: &[ValueType],
    has_universe: bool,
) -> Result<ValueType, OperatorError> {
    match rule {
        TypeRule::Input => Err(OperatorError::InputRequiresCompilerBinding),
        TypeRule::SameNumeric | TypeRule::RollingSame => {
            require_numeric(inputs)?;
            require_compatible(inputs, true)?;
            Ok(inputs[0].clone())
        }
        TypeRule::Multiply => {
            require_numeric(inputs)?;
            require_compatible(inputs, false)?;
            let mut output = inputs[0].clone();
            output.scalar = common_numeric_scalar(inputs);
            output.unit = multiplied_unit(inputs[0].unit, inputs[1].unit)?;
            Ok(output)
        }
        TypeRule::Divide => {
            require_numeric(inputs)?;
            require_compatible(inputs, false)?;
            let mut output = inputs[0].clone();
            output.scalar = ScalarType::Float64;
            output.unit = divided_unit(inputs[0].unit, inputs[1].unit)?;
            Ok(output)
        }
        TypeRule::UnaryNumeric | TypeRule::Lag | TypeRule::Passthrough => {
            if !matches!(rule, TypeRule::Passthrough) {
                require_numeric(inputs)?;
            }
            Ok(inputs[0].clone())
        }
        TypeRule::DimensionlessUnary => {
            require_numeric(inputs)?;
            if inputs[0].unit != Unit::Dimensionless {
                return Err(OperatorError::UnitMismatch);
            }
            let mut output = inputs[0].clone();
            output.scalar = ScalarType::Float64;
            Ok(output)
        }
        TypeRule::Compare => {
            require_compatible(inputs, true)?;
            let mut output = inputs[0].clone();
            output.scalar = ScalarType::Bool;
            output.unit = Unit::Dimensionless;
            Ok(output)
        }
        TypeRule::Where => {
            if inputs[0].scalar != ScalarType::Bool {
                return Err(OperatorError::ConditionMustBeBoolean);
            }
            require_compatible(&inputs[1..], true)?;
            require_same_domain_clock(inputs)?;
            Ok(inputs[1].clone())
        }
        TypeRule::IsNull => {
            let mut output = inputs[0].clone();
            output.scalar = ScalarType::Bool;
            output.unit = Unit::Dimensionless;
            Ok(output)
        }
        TypeRule::Return => {
            require_numeric(inputs)?;
            if inputs[0].unit != Unit::Price {
                return Err(OperatorError::UnitMismatch);
            }
            let mut output = inputs[0].clone();
            output.scalar = ScalarType::Float64;
            output.unit = Unit::Return;
            Ok(output)
        }
        TypeRule::RollingFloat => {
            require_numeric(inputs)?;
            let mut output = inputs[0].clone();
            output.scalar = ScalarType::Float64;
            Ok(output)
        }
        TypeRule::Zscore => {
            require_numeric(inputs)?;
            let mut output = inputs[0].clone();
            output.scalar = ScalarType::Float64;
            output.unit = Unit::Dimensionless;
            Ok(output)
        }
        TypeRule::Correlation => {
            require_numeric(inputs)?;
            require_same_domain_clock(inputs)?;
            let mut output = inputs[0].clone();
            output.scalar = ScalarType::Float64;
            output.unit = Unit::Dimensionless;
            Ok(output)
        }
        TypeRule::CrossSectionRank | TypeRule::CrossSectionPreserve => {
            require_numeric(inputs)?;
            require_same_domain_clock(inputs)?;
            require_cross_section_context(inputs, has_universe)?;
            let mut output = inputs[0].clone();
            output.scalar = ScalarType::Float64;
            output.domain = Domain::CrossSection;
            if rule == TypeRule::CrossSectionRank {
                output.unit = Unit::Dimensionless;
            }
            Ok(output)
        }
        TypeRule::GroupDemean => {
            if !inputs[0].is_numeric()
                || !matches!(inputs[1].scalar, ScalarType::Category | ScalarType::Utf8)
            {
                return Err(OperatorError::InvalidGroupDemeanInputs);
            }
            require_same_domain_clock(inputs)?;
            require_cross_section_context(inputs, has_universe)?;
            let mut output = inputs[0].clone();
            output.scalar = ScalarType::Float64;
            output.domain = Domain::CrossSection;
            Ok(output)
        }
        TypeRule::Neutralize => {
            require_numeric(inputs)?;
            require_same_domain_clock(inputs)?;
            require_cross_section_context(inputs, has_universe)?;
            let mut output = inputs[0].clone();
            output.scalar = ScalarType::Float64;
            output.domain = Domain::CrossSection;
            Ok(output)
        }
        TypeRule::Count => {
            let mut output = inputs[0].clone();
            output.scalar = ScalarType::UInt64;
            output.unit = Unit::Count;
            Ok(output)
        }
        TypeRule::PricePair => {
            require_numeric(inputs)?;
            require_same_domain_clock(inputs)?;
            if inputs.iter().any(|input| input.unit != Unit::Price) {
                return Err(OperatorError::UnitMismatch);
            }
            let mut output = inputs[0].clone();
            output.scalar = ScalarType::Float64;
            Ok(output)
        }
        TypeRule::Vwap | TypeRule::Turnover => {
            require_numeric(inputs)?;
            require_same_domain_clock(inputs)?;
            if (inputs[0].unit, inputs[1].unit) != (Unit::Price, Unit::Quantity) {
                return Err(OperatorError::UnitMismatch);
            }
            let mut output = inputs[0].clone();
            output.scalar = ScalarType::Float64;
            output.unit = if rule == TypeRule::Turnover {
                Unit::Currency
            } else {
                Unit::Price
            };
            Ok(output)
        }
    }
}

fn require_cross_section_context(
    inputs: &[ValueType],
    has_universe: bool,
) -> Result<(), OperatorError> {
    if !has_universe {
        return Err(OperatorError::UniverseRequired);
    }
    if inputs[0].clock == ClockKind::Event {
        return Err(OperatorError::CrossSectionEventClock);
    }
    Ok(())
}

fn require_numeric(inputs: &[ValueType]) -> Result<(), OperatorError> {
    if inputs.iter().all(ValueType::is_numeric) {
        Ok(())
    } else {
        Err(OperatorError::NumericInputRequired)
    }
}

fn require_compatible(inputs: &[ValueType], require_unit: bool) -> Result<(), OperatorError> {
    require_same_domain_clock(inputs)?;
    let first = &inputs[0];
    if inputs
        .iter()
        .skip(1)
        .any(|input| input.shape != first.shape || (require_unit && input.unit != first.unit))
    {
        return Err(if require_unit {
            OperatorError::UnitMismatch
        } else {
            OperatorError::ShapeMismatch
        });
    }
    Ok(())
}

fn require_same_domain_clock(inputs: &[ValueType]) -> Result<(), OperatorError> {
    let first = &inputs[0];
    if inputs
        .iter()
        .skip(1)
        .any(|input| input.domain != first.domain || input.clock != first.clock)
    {
        return Err(OperatorError::DomainOrClockMismatch);
    }
    Ok(())
}

fn common_numeric_scalar(inputs: &[ValueType]) -> ScalarType {
    if inputs
        .iter()
        .any(|input| matches!(input.scalar, ScalarType::Float32 | ScalarType::Float64))
    {
        ScalarType::Float64
    } else {
        inputs[0].scalar.clone()
    }
}

fn multiplied_unit(left: Unit, right: Unit) -> Result<Unit, OperatorError> {
    match (left, right) {
        (Unit::Dimensionless, other) | (other, Unit::Dimensionless) => Ok(other),
        (Unit::Price, Unit::Quantity) | (Unit::Quantity, Unit::Price) => Ok(Unit::Currency),
        _ => Err(OperatorError::UnsupportedUnitAlgebra { left, right }),
    }
}

fn divided_unit(left: Unit, right: Unit) -> Result<Unit, OperatorError> {
    match (left, right) {
        (same_left, same_right) if same_left == same_right => Ok(Unit::Dimensionless),
        (other, Unit::Dimensionless) => Ok(other),
        (Unit::Currency, Unit::Quantity) => Ok(Unit::Price),
        _ => Err(OperatorError::UnsupportedUnitAlgebra { left, right }),
    }
}

fn infer_history(
    descriptor: &OperatorDescriptor,
    args: &BTreeMap<String, Value>,
) -> Result<HistoryRequirement, OperatorError> {
    let is_history_operator = matches!(
        descriptor.type_rule,
        TypeRule::Lag
            | TypeRule::Return
            | TypeRule::RollingSame
            | TypeRule::RollingFloat
            | TypeRule::Zscore
            | TypeRule::Correlation
    );
    if !is_history_operator {
        return Ok(HistoryRequirement::default());
    }
    let observations = args
        .get("periods")
        .or_else(|| args.get("window_observations"))
        .map(parse_positive_u64)
        .transpose()?
        .unwrap_or(1);
    let duration_ns = args
        .get("window")
        .and_then(Value::as_str)
        .map(|value| {
            value
                .parse::<DurationValue>()
                .map(|duration| u64::try_from(duration.nanos()).unwrap_or(u64::MAX))
                .map_err(|_| OperatorError::InvalidHistoryArgument("window"))
        })
        .transpose()?
        .unwrap_or(0);
    let state_bytes = observations
        .checked_mul(descriptor.state_bytes_per_observation)
        .ok_or(OperatorError::StateSizeOverflow)?;
    Ok(HistoryRequirement {
        observations,
        duration_ns,
        state_bytes,
    })
}

fn parse_positive_u64(value: &Value) -> Result<u64, OperatorError> {
    value
        .as_u64()
        .filter(|value| *value > 0)
        .ok_or(OperatorError::InvalidHistoryArgument("periods"))
}

/// Operator registry, inference, or resource error.
#[derive(Debug, Error)]
pub enum OperatorError {
    #[error("operator registry hashing failed: {0}")]
    Canonical(#[from] CanonicalJsonError),
    #[error("unknown operator '{0}'")]
    UnknownOperator(String),
    #[error("operator '{operator}' expects {minimum}..={maximum} inputs, got {actual}")]
    InvalidArity {
        operator: String,
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    #[error("input@1 must be bound by the compiler")]
    InputRequiresCompilerBinding,
    #[error("operator requires numeric input")]
    NumericInputRequired,
    #[error("operator input units are incompatible")]
    UnitMismatch,
    #[error("operator input shapes are incompatible")]
    ShapeMismatch,
    #[error("operator input domains or clocks are incompatible")]
    DomainOrClockMismatch,
    #[error("where condition must be boolean")]
    ConditionMustBeBoolean,
    #[error("group_demean requires a numeric value and UTF-8/category group")]
    InvalidGroupDemeanInputs,
    #[error("cross-section operator requires universe_ref")]
    UniverseRequired,
    #[error("cross-section operator requires a barrier and cannot consume raw event clock")]
    CrossSectionEventClock,
    #[error("unsupported unit algebra: {left:?} and {right:?}")]
    UnsupportedUnitAlgebra { left: Unit, right: Unit },
    #[error("invalid positive history argument '{0}'")]
    InvalidHistoryArgument(&'static str),
    #[error("operator state size overflow")]
    StateSizeOverflow,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value(unit: Unit) -> ValueType {
        ValueType {
            scalar: ScalarType::Float64,
            shape: Shape::Series,
            domain: Domain::PerInstrument,
            clock: ClockKind::Bar,
            unit,
        }
    }

    #[test]
    fn registry_is_content_addressed_and_stable_ordered() {
        let left = OperatorRegistry::builtins().unwrap();
        let right = OperatorRegistry::builtins().unwrap();
        assert_eq!(left.fingerprint(), right.fingerprint());
        assert!(left.iter().count() >= 40);
        assert!(
            left.iter()
                .all(|descriptor| descriptor.stream_support == SupportLevel::Unsupported)
        );
    }

    #[test]
    fn registry_fingerprint_is_frozen() {
        let frozen: Value = serde_json::from_str(include_str!(
            "../../../schemas/operator-registry-fingerprint.json"
        ))
        .unwrap();
        let registry = OperatorRegistry::builtins().unwrap();
        assert_eq!(
            frozen["fingerprint"].as_str(),
            Some(registry.fingerprint().to_string().as_str())
        );
    }

    #[test]
    fn unit_and_domain_rules_reject_invalid_arithmetic() {
        let registry = OperatorRegistry::builtins().unwrap();
        assert!(
            registry
                .infer(
                    "add@1",
                    &[value(Unit::Price), value(Unit::Return)],
                    &BTreeMap::new(),
                    false,
                )
                .is_err()
        );
        let result = registry
            .infer(
                "div@1",
                &[value(Unit::Price), value(Unit::Price)],
                &BTreeMap::new(),
                false,
            )
            .unwrap();
        assert_eq!(result.output.unit, Unit::Dimensionless);
    }

    #[test]
    fn rolling_history_and_state_are_inferred() {
        let registry = OperatorRegistry::builtins().unwrap();
        let args = BTreeMap::from([("periods".to_owned(), Value::from(20))]);
        let result = registry
            .infer("rolling_mean@1", &[value(Unit::Price)], &args, false)
            .unwrap();
        assert_eq!(result.local_history.observations, 20);
        assert_eq!(result.local_history.state_bytes, 160);
    }
}
