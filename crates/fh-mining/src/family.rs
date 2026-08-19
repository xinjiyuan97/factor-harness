use std::collections::{BTreeMap, BTreeSet};

use fh_compiler::FactorCompiler;
use fh_ir::{FactorSpec, OperatorId};
use fh_types::{ContentHash, hash_canonical_json};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::MiningError;

/// Computes a structural family identity while erasing research annotations and parameter values.
///
/// Parameter names and types remain part of the identity, so numeric variants share selection
/// accounting while type-changing variants do not.
///
/// # Errors
///
/// Returns an error unless `spec` is an object or canonical hashing fails.
pub fn factor_family_fingerprint(spec: &Value) -> Result<ContentHash, MiningError> {
    let mut family = spec.clone();
    let object = family
        .as_object_mut()
        .ok_or(MiningError::FactorSpecMustBeObject)?;
    for annotation in [
        "name",
        "namespace",
        "description",
        "origin",
        "hypothesis_ref",
        "tags",
    ] {
        object.remove(annotation);
    }
    if let Some(output) = object.get_mut("output").and_then(Value::as_object_mut) {
        output.remove("name");
    }
    if let Some(parameters) = object.get_mut("parameters").and_then(Value::as_object_mut) {
        for parameter in parameters.values_mut() {
            let parameter_type = parameter
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("invalid")
                .to_owned();
            *parameter = serde_json::json!({"type": parameter_type});
        }
    }
    Ok(hash_canonical_json(&family)?)
}

/// Allowed one-node operator substitutions for deterministic typed grammar expansion.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MutationPlan {
    pub schema_version: String,
    pub replacements: BTreeMap<String, Vec<String>>,
    pub max_variants: usize,
}

/// One compiled, type-safe structural mutation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MutationVariant {
    pub mutation_id: ContentHash,
    pub family_fingerprint: ContentHash,
    pub factor_spec_hash: ContentHash,
    pub node_id: String,
    pub from_operator: String,
    pub to_operator: String,
    pub factor_spec: FactorSpec,
}

/// Rejected structural mutation and its deterministic compiler diagnostic.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RejectedMutation {
    pub node_id: String,
    pub from_operator: String,
    pub to_operator: String,
    pub diagnostic: String,
}

/// Complete mutation output; rejected proposals remain observable rather than disappearing.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MutationBatch {
    pub base_family_fingerprint: ContentHash,
    pub accepted: Vec<MutationVariant>,
    pub rejected: Vec<RejectedMutation>,
}

/// Compiler-backed grammar mutator. Only variants accepted by the real Rust compiler are emitted.
#[derive(Clone, Debug)]
pub struct TypedGrammarMutator {
    compiler: FactorCompiler,
}

impl TypedGrammarMutator {
    /// Creates a mutator bound to the immutable built-in operator registry.
    ///
    /// # Errors
    ///
    /// Returns an error if the operator registry cannot be constructed.
    pub fn builtins() -> Result<Self, MiningError> {
        Ok(Self {
            compiler: FactorCompiler::builtins()?,
        })
    }

    /// Expands one-node replacements, compiles every proposal, and preserves rejections.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid plan version, unknown source operators, or variant limits.
    pub fn mutate(
        &self,
        base: &FactorSpec,
        plan: &MutationPlan,
    ) -> Result<MutationBatch, MiningError> {
        if plan.schema_version != "1.0" {
            return Err(MiningError::UnsupportedVersion(plan.schema_version.clone()));
        }
        base.validate()?;
        let base_value = serde_json::to_value(base)?;
        let base_family_fingerprint = factor_family_fingerprint(&base_value)?;
        let present = base
            .expression
            .nodes
            .iter()
            .map(|node| node.operator.as_str())
            .collect::<BTreeSet<_>>();
        for source in plan.replacements.keys() {
            if !present.contains(source.as_str()) {
                return Err(MiningError::UnknownMutationOperator(source.clone()));
            }
        }

        let proposal_count = base
            .expression
            .nodes
            .iter()
            .map(|node| {
                plan.replacements
                    .get(node.operator.as_str())
                    .map_or(0, Vec::len)
            })
            .sum::<usize>();
        if proposal_count > plan.max_variants {
            return Err(MiningError::MutationLimitExceeded);
        }

        let mut accepted = Vec::new();
        let mut rejected = Vec::new();
        let mut seen = BTreeSet::new();
        for node_index in 0..base.expression.nodes.len() {
            let node = &base.expression.nodes[node_index];
            let Some(replacements) = plan.replacements.get(node.operator.as_str()) else {
                continue;
            };
            for replacement in replacements {
                let mut variant = base.clone();
                variant.expression.nodes[node_index].operator = OperatorId::parse(replacement)?;
                let factor_spec_hash = variant.semantic_hash()?;
                if !seen.insert(factor_spec_hash) {
                    continue;
                }
                match self.compiler.compile(&variant) {
                    Ok(_) => {
                        let variant_value = serde_json::to_value(&variant)?;
                        let family_fingerprint = factor_family_fingerprint(&variant_value)?;
                        let mutation_id = hash_canonical_json(&serde_json::json!({
                            "base_family_fingerprint": base_family_fingerprint,
                            "factor_spec_hash": factor_spec_hash,
                            "node_id": node.id,
                            "from_operator": node.operator,
                            "to_operator": replacement,
                        }))?;
                        accepted.push(MutationVariant {
                            mutation_id,
                            family_fingerprint,
                            factor_spec_hash,
                            node_id: node.id.clone(),
                            from_operator: node.operator.to_string(),
                            to_operator: replacement.clone(),
                            factor_spec: variant,
                        });
                    }
                    Err(error) => rejected.push(RejectedMutation {
                        node_id: node.id.clone(),
                        from_operator: node.operator.to_string(),
                        to_operator: replacement.clone(),
                        diagnostic: error.to_string(),
                    }),
                }
            }
        }
        accepted.sort_by_key(|variant| variant.mutation_id);
        rejected.sort_by(|left, right| {
            (&left.node_id, &left.to_operator).cmp(&(&right.node_id, &right.to_operator))
        });
        Ok(MutationBatch {
            base_family_fingerprint,
            accepted,
            rejected,
        })
    }
}
