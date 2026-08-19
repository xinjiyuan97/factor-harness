use std::{collections::BTreeMap, path::Path};

use arrow_select::concat::concat_batches;
use fh_compiler::{ExecutionPlan, FactorCompiler};
use fh_data::{DataSnapshotManifest, ScanRequest, scan_snapshot};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{BatchChunk, BatchEngine, BatchError, BatchOutput};

/// Snapshot scan statistics retained alongside factor execution evidence.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotScanStatistics {
    pub partitions_scanned: usize,
    pub partitions_pruned: usize,
    pub rows_read: u64,
    pub rows_returned: u64,
}

/// One compile → authorized scan → Arrow execute result.
#[derive(Debug)]
pub struct SnapshotExecutionOutput {
    pub plan: ExecutionPlan,
    pub factor_values: BatchOutput,
    pub scans: BTreeMap<String, SnapshotScanStatistics>,
}

/// Inputs to the local deterministic snapshot execution façade.
#[derive(Clone, Debug)]
pub struct SnapshotExecutionRequest<'a> {
    pub factor_spec_json: &'a str,
    pub snapshots: BTreeMap<String, &'a DataSnapshotManifest>,
    pub data_root: &'a Path,
    pub scan: ScanRequest,
}

/// Compiles a `FactorSpec`, derives projections, scans sealed snapshots under PIT filters,
/// validates aligned keys, and executes the Arrow plan.
///
/// Input aliases must already be row-aligned. Point-in-time fundamental/universe joins use
/// the dedicated `fh-data` indices before entering this façade; silently positional joins
/// are never attempted here.
///
/// # Errors
///
/// Returns an error for compile failures, missing/mismatched alias snapshots, scan failures,
/// no eligible rows, cross-alias alignment failures, or batch kernel errors.
pub fn execute_snapshot_factor(
    request: &SnapshotExecutionRequest<'_>,
) -> Result<SnapshotExecutionOutput, SnapshotExecutionError> {
    let plan = FactorCompiler::builtins()?.compile_json(request.factor_spec_json)?;
    let aliases = input_aliases(&plan)?;
    if request.snapshots.len() != aliases.len() {
        return Err(SnapshotExecutionError::SnapshotAliasesMismatch);
    }
    let mut inputs = BTreeMap::new();
    let mut scans = BTreeMap::new();
    for (alias, dataset_ref) in aliases {
        let manifest = request
            .snapshots
            .get(&alias)
            .ok_or_else(|| SnapshotExecutionError::MissingSnapshotAlias(alias.clone()))?;
        if manifest.dataset_ref != dataset_ref {
            return Err(SnapshotExecutionError::SnapshotDatasetMismatch {
                alias,
                expected: dataset_ref,
                actual: manifest.dataset_ref.clone(),
            });
        }
        let projection = plan
            .input_projections
            .get(&dataset_ref)
            .cloned()
            .ok_or_else(|| SnapshotExecutionError::PlanningInvariant(dataset_ref.clone()))?;
        let scan_request = ScanRequest {
            projection,
            partition_equals: request.scan.partition_equals.clone(),
            event_time_start: request.scan.event_time_start,
            event_time_end: request.scan.event_time_end,
            decision_time: request.scan.decision_time,
            batch_size: request.scan.batch_size,
        };
        let output = scan_snapshot(manifest, request.data_root, &scan_request)?;
        scans.insert(
            alias.clone(),
            SnapshotScanStatistics {
                partitions_scanned: output.partitions_scanned,
                partitions_pruned: output.partitions_pruned,
                rows_read: output.rows_read,
                rows_returned: output.rows_returned,
            },
        );
        let first = output
            .batches
            .first()
            .ok_or_else(|| SnapshotExecutionError::NoEligibleRows(alias.clone()))?;
        let batch = concat_batches(&first.schema(), &output.batches)?;
        inputs.insert(alias, batch);
    }
    let factor_values = BatchEngine.execute(&plan, &[BatchChunk { inputs }])?;
    Ok(SnapshotExecutionOutput {
        plan,
        factor_values,
        scans,
    })
}

fn input_aliases(plan: &ExecutionPlan) -> Result<BTreeMap<String, String>, SnapshotExecutionError> {
    let mut aliases = BTreeMap::new();
    for binding in plan
        .nodes
        .iter()
        .filter_map(|node| node.input_binding.as_ref())
    {
        if let Some(existing) =
            aliases.insert(binding.alias.clone(), binding.dataset_ref.to_string())
            && existing != binding.dataset_ref.as_str()
        {
            return Err(SnapshotExecutionError::PlanningInvariant(
                binding.alias.clone(),
            ));
        }
    }
    Ok(aliases)
}

/// Unified snapshot execution failure.
#[derive(Debug, Error)]
pub enum SnapshotExecutionError {
    #[error("factor compilation failed: {0}")]
    Compile(#[from] fh_compiler::CompileError),
    #[error("snapshot scan failed: {0}")]
    Scan(#[from] fh_data::ScanError),
    #[error("Arrow batch concatenation failed: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error("factor batch execution failed: {0}")]
    Batch(#[from] BatchError),
    #[error("provided snapshot aliases differ from compiled inputs")]
    SnapshotAliasesMismatch,
    #[error("missing snapshot for input alias '{0}'")]
    MissingSnapshotAlias(String),
    #[error("snapshot for alias '{alias}' is '{actual}', expected '{expected}'")]
    SnapshotDatasetMismatch {
        alias: String,
        expected: String,
        actual: String,
    },
    #[error("scan for input alias '{0}' returned no eligible rows")]
    NoEligibleRows(String),
    #[error("snapshot execution planning invariant failed at '{0}'")]
    PlanningInvariant(String),
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use fh_data::{load_manifest, materialize_golden_fixtures};
    use fh_types::{ContentHash, ObjectId, TimestampNs};
    use serde_json::Value;

    use super::*;
    use crate::{ArtifactInputs, publish_factor_artifact};

    fn repository_root() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf()
    }

    #[test]
    fn ten_golden_factors_scan_execute_publish_and_verify() {
        let workspace = tempfile::tempdir().unwrap();
        let materialized = materialize_golden_fixtures(
            &repository_root().join("fixtures/market"),
            workspace.path(),
        )
        .unwrap();
        let daily = materialized
            .datasets
            .iter()
            .find(|dataset| dataset.dataset_ref == "dataset:bars_1d@v1")
            .unwrap();
        let manifest = load_manifest(&daily.manifest_path).unwrap();
        let specs: Vec<Value> =
            serde_json::from_str(include_str!("../../../fixtures/factors/golden_specs.json"))
                .unwrap();

        for spec in specs {
            let source = serde_json::to_string(&spec).unwrap();
            let result = execute_snapshot_factor(&SnapshotExecutionRequest {
                factor_spec_json: &source,
                snapshots: BTreeMap::from([("bars".to_owned(), &manifest)]),
                data_root: workspace.path(),
                scan: ScanRequest {
                    decision_time: Some(
                        TimestampNs::parse("2026-08-13T07:00:00.100000000Z").unwrap(),
                    ),
                    ..ScanRequest::default()
                },
            })
            .unwrap();
            assert_eq!(result.factor_values.batch.num_rows(), 2);
            assert_eq!(result.scans["bars"].rows_returned, 2);
            let lineage = ArtifactInputs {
                snapshot_manifest_hash: manifest.manifest_hash.unwrap(),
                plan_hash: result.plan.plan_hash,
                split_plan_hash: ContentHash::digest(b"golden-split"),
                evaluation_plan_hash: ContentHash::digest(b"golden-evaluation"),
                simulation_policy_hash: None,
                engine_build_id: "golden-test".to_owned(),
            };
            let published = publish_factor_artifact(
                workspace.path(),
                ObjectId::new(),
                ObjectId::new(),
                lineage,
                &result.factor_values.batch,
            )
            .unwrap();
            published.manifest.verify(workspace.path()).unwrap();
        }
    }
}
