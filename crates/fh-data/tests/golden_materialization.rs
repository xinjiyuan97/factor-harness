use std::{collections::BTreeMap, fs::OpenOptions, io::Write, path::PathBuf};

use fh_data::{
    DatasetCatalog, QualityCode, ScanRequest, builtin_descriptors, load_manifest,
    materialize_golden_fixtures, scan_snapshot, validate_manifest,
};
use fh_types::TimestampNs;
use serde_json::json;

fn repository_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

#[test]
fn golden_csv_materializes_to_verified_parquet_snapshots() {
    let temporary = tempfile::tempdir().unwrap();
    let source = repository_root().join("fixtures/market");
    let result = materialize_golden_fixtures(&source, temporary.path()).unwrap();
    assert_eq!(result.datasets.len(), 4);

    let mut catalog = DatasetCatalog::with_builtins().unwrap();
    for dataset in &result.datasets {
        assert_eq!(dataset.row_count, 2);
        let manifest = load_manifest(&dataset.manifest_path).unwrap();
        manifest.verify_hash().unwrap();
        let report = validate_manifest(
            &manifest,
            temporary.path(),
            TimestampNs::parse("2026-08-14T10:10:00Z").unwrap(),
        )
        .unwrap();
        assert!(!report.blocks_strict_seal(), "{:#?}", report.violations);
        catalog.register_snapshot(manifest.clone()).unwrap();
        assert_eq!(catalog.snapshot(manifest.snapshot_id), Some(&manifest));
    }
}

#[test]
fn partition_tampering_is_detected() {
    let temporary = tempfile::tempdir().unwrap();
    let source = repository_root().join("fixtures/market");
    let result = materialize_golden_fixtures(&source, temporary.path()).unwrap();
    let dataset = &result.datasets[0];
    let manifest = load_manifest(&dataset.manifest_path).unwrap();
    OpenOptions::new()
        .append(true)
        .open(&dataset.partition_path)
        .unwrap()
        .write_all(b"tampered")
        .unwrap();

    let report = validate_manifest(
        &manifest,
        temporary.path(),
        TimestampNs::parse("2026-08-14T10:10:00Z").unwrap(),
    )
    .unwrap();
    assert!(report.blocks_strict_seal());
    assert!(report.violations.iter().any(|violation| {
        matches!(
            violation.code,
            QualityCode::PartitionHashMismatch | QualityCode::PartitionSizeMismatch
        )
    }));
}

#[test]
fn arrow_schema_fingerprints_are_frozen() {
    let expected_source =
        std::fs::read_to_string(repository_root().join("schemas/arrow-fingerprints.json")).unwrap();
    let expected: BTreeMap<String, String> = serde_json::from_str(&expected_source).unwrap();
    for descriptor in builtin_descriptors().unwrap() {
        assert_eq!(
            expected.get(descriptor.schema_id),
            Some(&descriptor.fingerprint.to_string()),
            "Arrow schema changed without a contract version update"
        );
    }
}

#[test]
fn scan_projects_prunes_and_enforces_decision_time() {
    let temporary = tempfile::tempdir().unwrap();
    let source = repository_root().join("fixtures/market");
    let result = materialize_golden_fixtures(&source, temporary.path()).unwrap();
    let daily = result
        .datasets
        .iter()
        .find(|dataset| dataset.dataset_ref == "dataset:bars_1d@v1")
        .unwrap();
    let manifest = load_manifest(&daily.manifest_path).unwrap();

    let unavailable = scan_snapshot(
        &manifest,
        temporary.path(),
        &ScanRequest {
            projection: vec!["instrument_id".to_owned(), "close_units".to_owned()],
            decision_time: Some(TimestampNs::parse("2026-08-13T07:00:00Z").unwrap()),
            ..ScanRequest::default()
        },
    )
    .unwrap();
    assert_eq!(unavailable.rows_read, 2);
    assert_eq!(unavailable.rows_returned, 0);

    let available = scan_snapshot(
        &manifest,
        temporary.path(),
        &ScanRequest {
            projection: vec!["instrument_id".to_owned(), "close_units".to_owned()],
            event_time_start: Some(TimestampNs::parse("2026-08-13T07:00:00Z").unwrap()),
            event_time_end: Some(TimestampNs::parse("2026-08-13T07:00:01Z").unwrap()),
            decision_time: Some(TimestampNs::parse("2026-08-13T07:00:00.100000000Z").unwrap()),
            ..ScanRequest::default()
        },
    )
    .unwrap();
    assert_eq!(available.rows_returned, 2);
    assert_eq!(available.batches[0].num_columns(), 2);
    assert_eq!(
        available.batches[0].schema().field(0).name(),
        "instrument_id"
    );
    assert_eq!(available.batches[0].schema().field(1).name(), "close_units");

    let pruned = scan_snapshot(
        &manifest,
        temporary.path(),
        &ScanRequest {
            partition_equals: BTreeMap::from([("venue".to_owned(), json!("XSHE"))]),
            ..ScanRequest::default()
        },
    )
    .unwrap();
    assert_eq!(pruned.partitions_scanned, 0);
    assert_eq!(pruned.partitions_pruned, 1);
    assert_eq!(pruned.rows_read, 0);
}
