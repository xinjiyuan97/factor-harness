//! `FactorSpec` type checking and deterministic execution-plan compilation.

use std::collections::{BTreeMap, BTreeSet};

use arrow_schema::{DataType, Field, TimeUnit};
use fh_data::{DataSchemaError, descriptor_for_ref};
use fh_ir::{
    Domain, FactorSpec, IrError, NullPolicy, OperatorId, OutputDtype, Parameter, ResourceRef, Unit,
};
use fh_operators::{
    ClockKind, HistoryRequirement, OperatorError, OperatorRegistry, ScalarType, Shape,
    SupportLevel, ValueType,
};
use fh_types::{CanonicalJsonError, ContentHash, hash_canonical_json};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

/// Compiler semantic version included in every plan identity.
pub const COMPILER_VERSION: &str = "1.0.0";

/// Execution stage family.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StageKind {
    Input,
    RowWise,
    Rolling,
    CrossSection,
    Sampling,
}

/// Bound input column for one `input@1` node.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct InputBinding {
    pub alias: String,
    pub dataset_ref: ResourceRef,
    pub field: String,
}

/// One typed node in topological execution order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PlanNode {
    pub id: String,
    pub operator: OperatorId,
    pub inputs: Vec<String>,
    pub args: BTreeMap<String, Value>,
    pub value_type: ValueType,
    pub required_history: HistoryRequirement,
    pub available_delay_ns: i64,
    pub stage: StageKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_binding: Option<InputBinding>,
}

/// Group of nodes executed under the same barrier semantics.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PlanStage {
    pub index: usize,
    pub kind: StageKind,
    pub node_ids: Vec<String>,
}

/// Explicit synchronization barrier required by an execution plan.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PlanBarrier {
    pub node_id: String,
    pub kind: BarrierKind,
    pub universe_ref: ResourceRef,
}

/// Barrier semantics.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarrierKind {
    UniverseCrossSection,
}

/// Immutable, self-hashed batch/stream execution plan.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExecutionPlan {
    pub plan_version: String,
    pub compiler_version: String,
    pub factor_spec_hash: ContentHash,
    pub plan_hash: ContentHash,
    pub operator_registry_hash: ContentHash,
    pub input_projections: BTreeMap<String, Vec<String>>,
    pub required_history: HistoryRequirement,
    pub inferred_warmup_observations: u64,
    pub inferred_warmup_duration_ns: u64,
    pub output_available_delay_ns: i64,
    pub stages: Vec<PlanStage>,
    pub barriers: Vec<PlanBarrier>,
    pub nodes: Vec<PlanNode>,
    pub root: String,
    pub output_type: ValueType,
    pub null_policy: NullPolicy,
    pub batch_support: SupportLevel,
    pub stream_support: SupportLevel,
}

impl ExecutionPlan {
    /// Recomputes and verifies the plan's content identity.
    ///
    /// # Errors
    ///
    /// Returns an error if canonical hashing fails or the plan was modified.
    pub fn verify_hash(&self) -> Result<(), CompileError> {
        let actual = hash_plan(self)?;
        if actual != self.plan_hash {
            return Err(CompileError::PlanHashMismatch {
                expected: self.plan_hash,
                actual,
            });
        }
        Ok(())
    }
}

/// Strict compiler backed by an immutable operator registry.
#[derive(Clone, Debug)]
pub struct FactorCompiler {
    registry: OperatorRegistry,
}

impl FactorCompiler {
    /// Creates a compiler using the P0 built-in registry.
    ///
    /// # Errors
    ///
    /// Returns an error if the registry fingerprint cannot be built.
    pub fn builtins() -> Result<Self, CompileError> {
        Ok(Self {
            registry: OperatorRegistry::builtins()?,
        })
    }

    /// Parses and compiles strict `FactorSpec` JSON.
    ///
    /// # Errors
    ///
    /// Returns contract, schema binding, type, leakage, resource, or hashing diagnostics.
    pub fn compile_json(&self, source: &str) -> Result<ExecutionPlan, CompileError> {
        self.compile(&FactorSpec::parse_json(source)?)
    }

    /// Compiles a validated spec into an immutable execution plan.
    ///
    /// # Errors
    ///
    /// Returns contract, schema binding, type, leakage, resource, or hashing diagnostics.
    #[allow(clippy::too_many_lines)]
    pub fn compile(&self, spec: &FactorSpec) -> Result<ExecutionPlan, CompileError> {
        spec.validate()?;
        let factor_spec_hash = spec.semantic_hash()?;
        let projections = validate_and_project_inputs(spec)?;
        let input_types = bind_input_types(spec)?;
        let ordered_nodes = topological_nodes(spec)?;
        let mut compiled = BTreeMap::<String, PlanNode>::new();
        let mut state_bytes = 0_u64;
        let mut batch_support = SupportLevel::Native;
        let mut stream_support = SupportLevel::Native;

        for node in &ordered_nodes {
            let descriptor = self
                .registry
                .get(node.operator.as_str())
                .ok_or_else(|| CompileError::UnknownOperator(node.operator.to_string()))?;
            if descriptor.batch_support == SupportLevel::Unsupported {
                batch_support = SupportLevel::Unsupported;
            }
            if descriptor.stream_support == SupportLevel::Unsupported {
                stream_support = SupportLevel::Unsupported;
            }
            let args = resolve_args(&node.args, &spec.parameters)?;
            let (value_type, local_history, processing_delay, binding) =
                if node.operator.name() == "input" {
                    if !node.inputs.is_empty() {
                        return Err(CompileError::InputNodeHasInputs(node.id.clone()));
                    }
                    let binding = parse_input_binding(&args, spec)?;
                    let value_type = input_types
                        .get(&(binding.alias.clone(), binding.field.clone()))
                        .cloned()
                        .ok_or_else(|| CompileError::UndeclaredInputField {
                            alias: binding.alias.clone(),
                            field: binding.field.clone(),
                        })?;
                    (value_type, HistoryRequirement::default(), 0, Some(binding))
                } else {
                    let inputs = node
                        .inputs
                        .iter()
                        .map(|input| {
                            compiled
                                .get(input)
                                .map(|node| node.value_type.clone())
                                .ok_or_else(|| CompileError::PlanningInvariant(input.clone()))
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    let inference = self.registry.infer(
                        node.operator.as_str(),
                        &inputs,
                        &args,
                        spec.universe_ref.is_some(),
                    )?;
                    (
                        inference.output,
                        inference.local_history,
                        inference.processing_delay_ns,
                        None,
                    )
                };
            let upstream_history = node
                .inputs
                .iter()
                .filter_map(|input| compiled.get(input))
                .fold(HistoryRequirement::default(), |history, node| {
                    history.combine(node.required_history)
                });
            let required_history = add_history(upstream_history, local_history)?;
            let upstream_delay = node
                .inputs
                .iter()
                .filter_map(|input| compiled.get(input))
                .map(|node| node.available_delay_ns)
                .max()
                .unwrap_or(0);
            let available_delay_ns = upstream_delay
                .checked_add(processing_delay)
                .ok_or(CompileError::AvailableDelayOverflow)?;
            state_bytes = state_bytes
                .checked_add(local_history.state_bytes)
                .ok_or(CompileError::StateSizeOverflow)?;
            let stage = stage_kind(node.operator.name());
            compiled.insert(
                node.id.clone(),
                PlanNode {
                    id: node.id.clone(),
                    operator: node.operator.clone(),
                    inputs: node.inputs.clone(),
                    args,
                    value_type,
                    required_history,
                    available_delay_ns,
                    stage,
                    input_binding: binding,
                },
            );
        }

        let nodes = ordered_nodes
            .iter()
            .map(|node| {
                compiled
                    .remove(&node.id)
                    .ok_or_else(|| CompileError::PlanningInvariant(node.id.clone()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let root = nodes
            .iter()
            .find(|node| node.id == spec.expression.root)
            .ok_or_else(|| CompileError::PlanningInvariant(spec.expression.root.clone()))?;
        validate_declared_output(spec, &root.value_type)?;
        let required_history = root.required_history;
        let output_type = root.value_type.clone();
        let root_available_delay_ns = root.available_delay_ns;
        validate_resource_limits(spec, required_history, state_bytes)?;
        let warmup_observations = spec
            .warmup
            .as_ref()
            .and_then(|warmup| warmup.min_observations)
            .unwrap_or(0)
            .max(required_history.observations);
        let warmup_duration = spec
            .warmup
            .as_ref()
            .and_then(|warmup| warmup.min_duration)
            .map_or(0, |duration| {
                u64::try_from(duration.nanos()).unwrap_or(u64::MAX)
            })
            .max(required_history.duration_ns);
        let output_available_delay_ns = root_available_delay_ns
            .checked_add(spec.availability.decision_delay.nanos())
            .ok_or(CompileError::AvailableDelayOverflow)?;
        let stages = build_stages(&nodes);
        let barriers = build_barriers(&nodes, spec)?;
        let mut plan = ExecutionPlan {
            plan_version: "1.0".to_owned(),
            compiler_version: COMPILER_VERSION.to_owned(),
            factor_spec_hash,
            plan_hash: ContentHash::digest(b"staged-plan"),
            operator_registry_hash: self.registry.fingerprint(),
            input_projections: projections,
            required_history,
            inferred_warmup_observations: warmup_observations,
            inferred_warmup_duration_ns: warmup_duration,
            output_available_delay_ns,
            stages,
            barriers,
            nodes,
            root: spec.expression.root.clone(),
            output_type,
            null_policy: spec.null_policy.unwrap_or(NullPolicy::Propagate),
            batch_support,
            stream_support,
        };
        plan.plan_hash = hash_plan(&plan)?;
        Ok(plan)
    }
}

fn hash_plan(plan: &ExecutionPlan) -> Result<ContentHash, CompileError> {
    let mut value = serde_json::to_value(plan)?;
    value
        .as_object_mut()
        .ok_or(CompileError::PlanSerializationInvariant)?
        .remove("plan_hash");
    hash_canonical_json(&value).map_err(CompileError::Canonical)
}

fn validate_and_project_inputs(
    spec: &FactorSpec,
) -> Result<BTreeMap<String, Vec<String>>, CompileError> {
    let mut projections = BTreeMap::new();
    for input in &spec.inputs {
        if input.dataset_ref.namespace() != "dataset" {
            return Err(CompileError::InvalidDatasetRef(
                input.dataset_ref.to_string(),
            ));
        }
        let descriptor = descriptor_for_ref(input.dataset_ref.as_str())?;
        let mut fields = input.fields.iter().cloned().collect::<BTreeSet<_>>();
        for field in &fields {
            descriptor.schema.field_with_name(field).map_err(|_| {
                CompileError::UnknownDatasetField {
                    dataset_ref: input.dataset_ref.to_string(),
                    field: field.clone(),
                }
            })?;
        }
        for execution_key in ["instrument_id", "event_time", "available_at"] {
            if descriptor.schema.field_with_name(execution_key).is_ok() {
                fields.insert(execution_key.to_owned());
            }
        }
        projections.insert(input.dataset_ref.to_string(), fields.into_iter().collect());
    }
    Ok(projections)
}

fn bind_input_types(
    spec: &FactorSpec,
) -> Result<BTreeMap<(String, String), ValueType>, CompileError> {
    let mut types = BTreeMap::new();
    for input in &spec.inputs {
        let descriptor = descriptor_for_ref(input.dataset_ref.as_str())?;
        for field_name in &input.fields {
            let field = descriptor.schema.field_with_name(field_name).map_err(|_| {
                CompileError::UnknownDatasetField {
                    dataset_ref: input.dataset_ref.to_string(),
                    field: field_name.clone(),
                }
            })?;
            types.insert(
                (input.alias.clone(), field_name.clone()),
                value_type_for_field(field, &spec.clock)?,
            );
        }
    }
    Ok(types)
}

fn value_type_for_field(field: &Field, clock: &fh_ir::Clock) -> Result<ValueType, CompileError> {
    let scalar = match field.data_type() {
        DataType::Boolean => ScalarType::Bool,
        DataType::Int32 => ScalarType::Int32,
        DataType::Int64 => field
            .metadata()
            .get("fh.fixed_scale")
            .map(|scale| {
                scale
                    .parse::<u8>()
                    .map(|scale| ScalarType::FixedI64 { scale })
                    .map_err(|_| CompileError::InvalidFieldMetadata(field.name().clone()))
            })
            .transpose()?
            .unwrap_or(ScalarType::Int64),
        DataType::UInt32 => ScalarType::UInt32,
        DataType::UInt64 => ScalarType::UInt64,
        DataType::Float32 => ScalarType::Float32,
        DataType::Float64 => ScalarType::Float64,
        DataType::Decimal128(precision, scale) => ScalarType::Decimal128 {
            precision: *precision,
            scale: *scale,
        },
        DataType::Timestamp(TimeUnit::Nanosecond, _) => ScalarType::TimestampNsUtc,
        DataType::Date32 => ScalarType::Date32,
        DataType::Utf8 => ScalarType::Utf8,
        unsupported => {
            return Err(CompileError::UnsupportedInputType(format!(
                "{unsupported:?}"
            )));
        }
    };
    let unit = field
        .metadata()
        .get("fh.unit")
        .and_then(|unit| match unit.as_str() {
            "price" => Some(Unit::Price),
            "quantity" => Some(Unit::Quantity),
            "currency" => Some(Unit::Currency),
            "dimensionless" => Some(Unit::Dimensionless),
            _ => None,
        })
        .unwrap_or_else(|| infer_field_unit(field.name()));
    Ok(ValueType {
        scalar,
        shape: Shape::Series,
        domain: Domain::PerInstrument,
        clock: ClockKind::from(clock),
        unit,
    })
}

fn infer_field_unit(name: &str) -> Unit {
    if name.contains("count") || name == "revision_seq" || name == "quality_flags" {
        Unit::Count
    } else if name.ends_with("_time") || name.ends_with("_at") {
        Unit::Duration
    } else {
        Unit::Dimensionless
    }
}

fn topological_nodes(spec: &FactorSpec) -> Result<Vec<&fh_ir::NodeSpec>, CompileError> {
    let nodes = spec
        .expression
        .nodes
        .iter()
        .map(|node| (node.id.as_str(), node))
        .collect::<BTreeMap<_, _>>();
    let mut ordered = Vec::with_capacity(nodes.len());
    let mut visited = BTreeSet::new();
    visit_plan_node(&spec.expression.root, &nodes, &mut visited, &mut ordered)?;
    Ok(ordered)
}

fn visit_plan_node<'a>(
    id: &str,
    nodes: &BTreeMap<&str, &'a fh_ir::NodeSpec>,
    visited: &mut BTreeSet<String>,
    ordered: &mut Vec<&'a fh_ir::NodeSpec>,
) -> Result<(), CompileError> {
    if visited.contains(id) {
        return Ok(());
    }
    let node = nodes
        .get(id)
        .ok_or_else(|| CompileError::PlanningInvariant(id.to_owned()))?;
    for input in &node.inputs {
        visit_plan_node(input, nodes, visited, ordered)?;
    }
    visited.insert(id.to_owned());
    ordered.push(node);
    Ok(())
}

fn resolve_args(
    args: &BTreeMap<String, Value>,
    parameters: &BTreeMap<String, Parameter>,
) -> Result<BTreeMap<String, Value>, CompileError> {
    args.iter()
        .map(|(name, value)| Ok((name.clone(), resolve_value(value, parameters)?)))
        .collect()
}

fn resolve_value(
    value: &Value,
    parameters: &BTreeMap<String, Parameter>,
) -> Result<Value, CompileError> {
    match value {
        Value::String(reference) if reference.starts_with('$') => {
            let name = &reference[1..];
            let parameter = parameters
                .get(name)
                .ok_or_else(|| CompileError::UnknownParameter(name.to_owned()))?;
            parameter_value(parameter)
        }
        Value::Array(values) => values
            .iter()
            .map(|value| resolve_value(value, parameters))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        Value::Object(values) => values
            .iter()
            .map(|(name, value)| Ok((name.clone(), resolve_value(value, parameters)?)))
            .collect::<Result<serde_json::Map<_, _>, _>>()
            .map(Value::Object),
        other => Ok(other.clone()),
    }
}

fn parameter_value(parameter: &Parameter) -> Result<Value, CompileError> {
    match parameter {
        Parameter::Bool(value) => Ok(Value::Bool(*value)),
        Parameter::Int(value) => Ok(Value::from(*value)),
        Parameter::Float(value) => serde_json::Number::from_f64(*value)
            .map(Value::Number)
            .ok_or(CompileError::NonFiniteParameter),
        Parameter::String(value) => Ok(Value::String(value.clone())),
        Parameter::Duration(value) => Ok(Value::String(value.to_string())),
    }
}

fn parse_input_binding(
    args: &BTreeMap<String, Value>,
    spec: &FactorSpec,
) -> Result<InputBinding, CompileError> {
    if args.len() != 2 {
        return Err(CompileError::InvalidInputArguments);
    }
    let alias = args
        .get("source")
        .and_then(Value::as_str)
        .ok_or(CompileError::InvalidInputArguments)?;
    let field = args
        .get("field")
        .and_then(Value::as_str)
        .ok_or(CompileError::InvalidInputArguments)?;
    let input = spec
        .inputs
        .iter()
        .find(|input| input.alias == alias)
        .ok_or_else(|| CompileError::UnknownInputAlias(alias.to_owned()))?;
    if !input.fields.iter().any(|declared| declared == field) {
        return Err(CompileError::UndeclaredInputField {
            alias: alias.to_owned(),
            field: field.to_owned(),
        });
    }
    Ok(InputBinding {
        alias: alias.to_owned(),
        dataset_ref: input.dataset_ref.clone(),
        field: field.to_owned(),
    })
}

fn add_history(
    upstream: HistoryRequirement,
    local: HistoryRequirement,
) -> Result<HistoryRequirement, CompileError> {
    Ok(HistoryRequirement {
        observations: upstream
            .observations
            .checked_add(local.observations)
            .ok_or(CompileError::HistoryOverflow)?,
        duration_ns: upstream
            .duration_ns
            .checked_add(local.duration_ns)
            .ok_or(CompileError::HistoryOverflow)?,
        state_bytes: upstream
            .state_bytes
            .checked_add(local.state_bytes)
            .ok_or(CompileError::StateSizeOverflow)?,
    })
}

fn stage_kind(operator: &str) -> StageKind {
    if operator == "input" {
        StageKind::Input
    } else if matches!(
        operator,
        "lag"
            | "diff"
            | "return"
            | "rolling_sum"
            | "rolling_mean"
            | "rolling_std"
            | "rolling_min"
            | "rolling_max"
            | "rolling_corr"
            | "ewm"
            | "zscore_ts"
    ) {
        StageKind::Rolling
    } else if matches!(
        operator,
        "rank_cs" | "zscore_cs" | "winsorize_cs" | "group_demean" | "neutralize_linear"
    ) {
        StageKind::CrossSection
    } else if matches!(
        operator,
        "resample_bar" | "last" | "first" | "vwap" | "count"
    ) {
        StageKind::Sampling
    } else {
        StageKind::RowWise
    }
}

fn build_stages(nodes: &[PlanNode]) -> Vec<PlanStage> {
    let mut stages: Vec<PlanStage> = Vec::new();
    for node in nodes {
        if let Some(stage) = stages.last_mut()
            && stage.kind == node.stage
        {
            stage.node_ids.push(node.id.clone());
            continue;
        }
        stages.push(PlanStage {
            index: stages.len(),
            kind: node.stage,
            node_ids: vec![node.id.clone()],
        });
    }
    stages
}

fn build_barriers(nodes: &[PlanNode], spec: &FactorSpec) -> Result<Vec<PlanBarrier>, CompileError> {
    nodes
        .iter()
        .filter(|node| node.stage == StageKind::CrossSection)
        .map(|node| {
            Ok(PlanBarrier {
                node_id: node.id.clone(),
                kind: BarrierKind::UniverseCrossSection,
                universe_ref: spec
                    .universe_ref
                    .clone()
                    .ok_or(CompileError::MissingUniverse)?,
            })
        })
        .collect()
}

fn validate_declared_output(spec: &FactorSpec, inferred: &ValueType) -> Result<(), CompileError> {
    let dtype_matches = matches!(
        (spec.output.dtype, &inferred.scalar),
        (OutputDtype::Bool, ScalarType::Bool)
            | (
                OutputDtype::Int64,
                ScalarType::Int64 | ScalarType::FixedI64 { .. }
            )
            | (OutputDtype::Float32, ScalarType::Float32)
            | (
                OutputDtype::Float64,
                ScalarType::Float32 | ScalarType::Float64
            )
    );
    if !dtype_matches {
        return Err(CompileError::OutputDtypeMismatch {
            declared: spec.output.dtype,
            inferred: inferred.scalar.clone(),
        });
    }
    if spec.output.unit != inferred.unit {
        return Err(CompileError::OutputUnitMismatch {
            declared: spec.output.unit,
            inferred: inferred.unit,
        });
    }
    if spec.output.domain != inferred.domain {
        return Err(CompileError::OutputDomainMismatch {
            declared: spec.output.domain,
            inferred: inferred.domain,
        });
    }
    Ok(())
}

fn validate_resource_limits(
    spec: &FactorSpec,
    history: HistoryRequirement,
    state_bytes: u64,
) -> Result<(), CompileError> {
    let Some(limits) = &spec.resource_limits else {
        return Ok(());
    };
    if limits
        .max_lookback_ns
        .is_some_and(|maximum| history.duration_ns > maximum)
    {
        return Err(CompileError::LookbackLimitExceeded {
            required: history.duration_ns,
            maximum: limits.max_lookback_ns.unwrap_or_default(),
        });
    }
    if limits
        .max_state_bytes_per_instrument
        .is_some_and(|maximum| state_bytes > maximum)
    {
        return Err(CompileError::StateLimitExceeded {
            required: state_bytes,
            maximum: limits.max_state_bytes_per_instrument.unwrap_or_default(),
        });
    }
    Ok(())
}

/// Compiler diagnostic.
#[derive(Debug, Error)]
pub enum CompileError {
    #[error("Factor IR error: {0}")]
    Ir(#[from] IrError),
    #[error("dataset schema error: {0}")]
    DataSchema(#[from] DataSchemaError),
    #[error("operator error: {0}")]
    Operator(#[from] OperatorError),
    #[error("plan JSON serialization failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("plan canonical hashing failed: {0}")]
    Canonical(#[from] CanonicalJsonError),
    #[error("unknown operator '{0}'")]
    UnknownOperator(String),
    #[error("input reference is not a dataset: '{0}'")]
    InvalidDatasetRef(String),
    #[error("dataset '{dataset_ref}' has no declared field '{field}'")]
    UnknownDatasetField { dataset_ref: String, field: String },
    #[error("unsupported Arrow input type '{0}'")]
    UnsupportedInputType(String),
    #[error("invalid logical metadata for field '{0}'")]
    InvalidFieldMetadata(String),
    #[error("input@1 node '{0}' cannot have graph inputs")]
    InputNodeHasInputs(String),
    #[error("input@1 args must contain only string source and field")]
    InvalidInputArguments,
    #[error("unknown input alias '{0}'")]
    UnknownInputAlias(String),
    #[error("input field '{alias}.{field}' was not declared")]
    UndeclaredInputField { alias: String, field: String },
    #[error("unknown parameter '${0}'")]
    UnknownParameter(String),
    #[error("floating parameter must be finite")]
    NonFiniteParameter,
    #[error("compiler planning invariant failed at node '{0}'")]
    PlanningInvariant(String),
    #[error("history requirement overflow")]
    HistoryOverflow,
    #[error("state size overflow")]
    StateSizeOverflow,
    #[error("available-at delay overflow")]
    AvailableDelayOverflow,
    #[error("cross-section plan is missing universe_ref")]
    MissingUniverse,
    #[error("declared output dtype {declared:?} does not match inferred {inferred:?}")]
    OutputDtypeMismatch {
        declared: OutputDtype,
        inferred: ScalarType,
    },
    #[error("declared output unit {declared:?} does not match inferred {inferred:?}")]
    OutputUnitMismatch { declared: Unit, inferred: Unit },
    #[error("declared output domain {declared:?} does not match inferred {inferred:?}")]
    OutputDomainMismatch { declared: Domain, inferred: Domain },
    #[error("lookback {required}ns exceeds limit {maximum}ns")]
    LookbackLimitExceeded { required: u64, maximum: u64 },
    #[error("state {required} bytes exceeds per-instrument limit {maximum}")]
    StateLimitExceeded { required: u64, maximum: u64 },
    #[error("execution plan did not serialize as an object")]
    PlanSerializationInvariant,
    #[error("plan hash mismatch: expected {expected}, computed {actual}")]
    PlanHashMismatch {
        expected: ContentHash,
        actual: ContentHash,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    const GOLDEN: &str = include_str!("../../../fixtures/contracts/factor_spec.valid.json");

    #[test]
    fn golden_momentum_compiles_with_history_and_cross_section_barrier() {
        let compiler = FactorCompiler::builtins().unwrap();
        let plan = compiler.compile_json(GOLDEN).unwrap();
        plan.verify_hash().unwrap();
        assert_eq!(plan.required_history.observations, 20);
        assert_eq!(plan.inferred_warmup_observations, 21);
        assert_eq!(plan.barriers.len(), 1);
        assert_eq!(plan.output_type.domain, Domain::CrossSection);
        assert_eq!(plan.output_type.unit, Unit::Dimensionless);
        assert_eq!(plan.input_projections["dataset:bars_1d@v1"].len(), 4);
    }

    #[test]
    fn incompatible_units_are_rejected() {
        let invalid = GOLDEN.replace("\"return@1\"", "\"log@1\"");
        let compiler = FactorCompiler::builtins().unwrap();
        assert!(compiler.compile_json(&invalid).is_err());
    }

    #[test]
    fn plan_identity_detects_mutation() {
        let compiler = FactorCompiler::builtins().unwrap();
        let mut plan = compiler.compile_json(GOLDEN).unwrap();
        plan.inferred_warmup_observations += 1;
        assert!(matches!(
            plan.verify_hash(),
            Err(CompileError::PlanHashMismatch { .. })
        ));
    }

    #[test]
    fn materialized_news_or_policy_feature_is_a_typed_factor_input() {
        let spec = serde_json::json!({
            "schema_version": "1.0",
            "name": "event_sentiment",
            "namespace": "research.events",
            "description": "PIT materialized event feature",
            "origin": {"kind": "human"},
            "clock": {"kind": "bar", "interval": "1d", "phase": "close"},
            "inputs": [{
                "alias": "events",
                "dataset_ref": "dataset:event_features@v1",
                "fields": ["value_f64"]
            }],
            "parameters": {},
            "expression": {
                "root": "value",
                "nodes": [{
                    "id": "value",
                    "op": "input@1",
                    "args": {"source": "events", "field": "value_f64"}
                }]
            },
            "availability": {"decision_delay": "0ns", "late_data_policy": "reject"},
            "null_policy": "propagate",
            "warmup": {"min_observations": 1},
            "output": {
                "name": "value",
                "dtype": "float64",
                "unit": "dimensionless",
                "domain": "per_instrument"
            },
            "resource_limits": {"max_nodes": 8, "max_state_bytes_per_instrument": 0},
            "tags": ["news", "policy"]
        });
        let plan = FactorCompiler::builtins()
            .unwrap()
            .compile_json(&spec.to_string())
            .unwrap();
        assert_eq!(plan.output_type.scalar, ScalarType::Float64);
        assert_eq!(
            plan.input_projections["dataset:event_features@v1"],
            ["available_at", "event_time", "instrument_id", "value_f64"]
        );
    }
}
