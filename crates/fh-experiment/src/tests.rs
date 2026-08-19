use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Barrier},
    thread,
};

use arrow_array::{ArrayRef, Float64Array, RecordBatch};
use fh_batch::{ArtifactInputs, publish_factor_artifact};
use fh_data::{load_manifest, materialize_golden_fixtures};
use fh_eval::{
    DateRange, DateValue, EvaluationPlan, EvaluationView, Evaluator, FactorObservation, MetricSpec,
    MetricVisibility, SamplePolicy, SplitPlan, SplitSegment, SplitSegments, TradingDays,
    WalkForward,
};
use fh_ir::ResourceRef;
use fh_labels::LabelValue;
use fh_types::{ContentHash, ObjectId, TimestampNs};
use tempfile::TempDir;

use crate::{
    AccessGrant, AccessLimits, BeginAttempt, BudgetAmounts, CandidateState, Capability,
    CommitResult, Confidence, CreateCandidate, CreateExperiment, CreateRun,
    DataSnapshotSetManifest, DataSnapshotSetMember, Decision, DecisionAction, ExperimentDescriptor,
    ExperimentError, ExperimentState, RegisterDataSnapshot, RegisterDataSnapshotSet, RunBudget,
    SqliteExperimentStore,
};

struct Harness {
    workspace: TempDir,
    store: SqliteExperimentStore,
    run_id: ObjectId,
    snapshot_id: ObjectId,
    source_snapshot_id: ObjectId,
    snapshot_manifest_hash: ContentHash,
    candidate_id: ObjectId,
    plan_hash: ContentHash,
}

fn hash(name: &str) -> ContentHash {
    ContentHash::digest(name.as_bytes())
}

fn repository_root() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn harness() -> Harness {
    let workspace = tempfile::tempdir().unwrap();
    let store =
        SqliteExperimentStore::open(workspace.path().join("metadata.sqlite"), workspace.path())
            .unwrap();
    let materialized =
        materialize_golden_fixtures(&repository_root().join("fixtures/market"), workspace.path())
            .unwrap();
    let mut members = Vec::new();
    let mut source_snapshot_id = None;
    for dataset in materialized.datasets {
        let manifest = load_manifest(&dataset.manifest_path).unwrap();
        store
            .register_data_snapshot(&RegisterDataSnapshot {
                manifest: manifest.clone(),
                actor: "test".to_owned(),
                trace_id: "trace-snapshot".to_owned(),
                idempotency_key: format!("snapshot:{}", manifest.snapshot_id),
            })
            .unwrap();
        if manifest.dataset_ref == "dataset:bars_1d@v1" {
            source_snapshot_id = Some(manifest.snapshot_id);
        }
        members.push(DataSnapshotSetMember {
            dataset_ref: manifest.dataset_ref,
            snapshot_id: manifest.snapshot_id,
            manifest_hash: manifest.manifest_hash.unwrap(),
        });
    }
    let snapshot_manifest = DataSnapshotSetManifest::new(ObjectId::new(), members).unwrap();
    let snapshot_id = snapshot_manifest.snapshot_id;
    let snapshot_manifest_hash = snapshot_manifest.manifest_hash;
    store
        .register_data_snapshot_set(&RegisterDataSnapshotSet {
            manifest: snapshot_manifest,
            actor: "test".to_owned(),
            trace_id: "trace-snapshot-set".to_owned(),
            idempotency_key: "snapshot-set".to_owned(),
        })
        .unwrap();
    let run = store
        .create_run(&CreateRun {
            objective_hash: hash("objective"),
            policy_hash: hash("policy"),
            snapshot_id,
            budget: RunBudget {
                experiments: 10,
                candidates: 10,
                scan_bytes: 10_000,
                cpu_seconds: 100,
                wall_seconds: 3_600,
            },
            actor: "test".to_owned(),
            trace_id: "trace-run".to_owned(),
            idempotency_key: "run-1".to_owned(),
        })
        .unwrap();
    let plan_hash = hash("plan");
    let candidate = store
        .create_candidate(&CreateCandidate {
            run_id: run.id,
            factor_spec_hash: hash("factor"),
            family_fingerprint: hash("family"),
            plan_hash,
            actor: "test".to_owned(),
            trace_id: "trace-candidate".to_owned(),
            idempotency_key: "candidate-1".to_owned(),
        })
        .unwrap();
    Harness {
        workspace,
        store,
        run_id: run.id,
        snapshot_id,
        source_snapshot_id: source_snapshot_id.unwrap(),
        snapshot_manifest_hash,
        candidate_id: candidate.id,
        plan_hash,
    }
}

fn grant(capability: Capability) -> AccessGrant {
    AccessGrant {
        actor: "policy".to_owned(),
        capabilities: BTreeSet::from([capability]),
        selection: AccessLimits {
            max_family_accesses: Some(1),
            max_total_accesses: Some(2),
        },
        locked_test: AccessLimits {
            max_family_accesses: Some(1),
            max_total_accesses: Some(1),
        },
    }
}

fn experiment_request(harness: &Harness, view: EvaluationView, key: &str) -> CreateExperiment {
    CreateExperiment {
        descriptor: ExperimentDescriptor {
            run_id: harness.run_id,
            candidate_id: harness.candidate_id,
            snapshot_id: harness.snapshot_id,
            split_plan_hash: hash("split"),
            evaluation_plan_hash: hash("evaluation"),
            simulation_policy_hash: None,
            engine_build_id: "test-engine".to_owned(),
            plan_hash: harness.plan_hash,
            view,
        },
        reserve: BudgetAmounts {
            experiments: 1,
            scan_bytes: 100,
            cpu_seconds: 2,
        },
        trace_id: "trace-experiment".to_owned(),
        idempotency_key: key.to_owned(),
    }
}

#[test]
fn restricted_split_is_denied_and_audited() {
    let harness = harness();
    let request = experiment_request(&harness, EvaluationView::Selection, "selection-denied");
    let result = harness
        .store
        .create_experiment(&grant(Capability::ExperimentScreen), &request);
    assert!(matches!(
        result,
        Err(ExperimentError::AuthorizationDenied {
            capability: "experiment:selection"
        })
    ));
    let audits = harness.store.audit_events(100).unwrap();
    assert!(
        audits
            .iter()
            .any(|event| event.action == "experiment.authorization_denied")
    );
    assert_eq!(
        harness.store.budget_state(harness.run_id).unwrap().reserved,
        BudgetAmounts::default()
    );
}

#[test]
fn low_level_decision_api_cannot_bypass_promotion_policy() {
    let harness = harness();
    let result = harness.store.append_decision(&Decision {
        id: None,
        run_id: harness.run_id,
        candidate_id: harness.candidate_id,
        action: DecisionAction::RequestPromotion,
        evidence_refs: Vec::new(),
        reasoning_summary: "attempted low-level promotion".to_owned(),
        next_hypothesis_delta: None,
        confidence: Confidence::Low,
        actor: "untrusted-client".to_owned(),
        trace_id: "trace-bypass".to_owned(),
        idempotency_key: "promotion-bypass".to_owned(),
        created_at: None,
    });
    assert!(matches!(
        result,
        Err(ExperimentError::PromotionAuthorizationRequired)
    ));
    assert_eq!(
        harness
            .store
            .get_candidate(harness.candidate_id)
            .unwrap()
            .state,
        CandidateState::Compiled
    );
}

#[test]
fn concurrent_idempotent_screen_creates_one_experiment_and_one_reservation() {
    const WORKERS: usize = 8;
    let harness = harness();
    let store = harness.store.clone();
    let request = Arc::new(experiment_request(
        &harness,
        EvaluationView::Exploration,
        "same-screen",
    ));
    let grant = Arc::new(grant(Capability::ExperimentScreen));
    let barrier = Arc::new(Barrier::new(WORKERS));
    let handles = (0..WORKERS)
        .map(|_| {
            let store = store.clone();
            let request = Arc::clone(&request);
            let grant = Arc::clone(&grant);
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                store.create_experiment(&grant, &request).unwrap().id
            })
        })
        .collect::<Vec<_>>();
    let ids = handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(ids.len(), 1);
    let experiment_id = *ids.iter().next().unwrap();
    let mut semantic_duplicate = (*request).clone();
    semantic_duplicate.idempotency_key = "same-semantics-new-key".to_owned();
    assert_eq!(
        harness
            .store
            .create_experiment(&grant, &semantic_duplicate)
            .unwrap()
            .id,
        experiment_id
    );
    let budget = harness.store.budget_state(harness.run_id).unwrap();
    assert_eq!(budget.reserved.experiments, 1);
    assert_eq!(budget.reserved.scan_bytes, 100);
    let audit = harness.store.audit_events(100).unwrap();
    assert_eq!(
        audit
            .iter()
            .filter(|event| event.action == "experiment.idempotency_reused")
            .count(),
        WORKERS - 1
    );
    assert!(
        audit
            .iter()
            .any(|event| event.action == "experiment.cache_reused")
    );
}

#[test]
fn candidate_and_wall_budgets_are_hard_transactional_limits() {
    let harness = harness();
    let run = harness
        .store
        .create_run(&CreateRun {
            objective_hash: hash("candidate-limited-objective"),
            policy_hash: hash("candidate-limited-policy"),
            snapshot_id: harness.snapshot_id,
            budget: RunBudget {
                experiments: 10,
                candidates: 1,
                scan_bytes: 10_000,
                cpu_seconds: 100,
                wall_seconds: 3_600,
            },
            actor: "test".to_owned(),
            trace_id: "trace-candidate-budget".to_owned(),
            idempotency_key: "candidate-budget-run".to_owned(),
        })
        .unwrap();
    let barrier = Arc::new(Barrier::new(3));
    let mut workers = Vec::new();
    for ordinal in 0..2 {
        let store = harness.store.clone();
        let barrier = Arc::clone(&barrier);
        workers.push(thread::spawn(move || {
            barrier.wait();
            store.create_candidate(&CreateCandidate {
                run_id: run.id,
                factor_spec_hash: hash(&format!("candidate-factor-{ordinal}")),
                family_fingerprint: hash(&format!("candidate-family-{ordinal}")),
                plan_hash: hash(&format!("candidate-plan-{ordinal}")),
                actor: "test".to_owned(),
                trace_id: "trace-concurrent-candidate".to_owned(),
                idempotency_key: format!("concurrent-candidate-{ordinal}"),
            })
        }));
    }
    barrier.wait();
    let results = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter(|result| matches!(
                result,
                Err(ExperimentError::BudgetExceeded {
                    resource: "candidates"
                })
            ))
            .count(),
        1
    );
    assert_eq!(
        harness
            .store
            .budget_state(run.id)
            .unwrap()
            .consumed
            .candidates,
        1
    );

    let expired = harness
        .store
        .create_run(&CreateRun {
            objective_hash: hash("wall-limited-objective"),
            policy_hash: hash("wall-limited-policy"),
            snapshot_id: harness.snapshot_id,
            budget: RunBudget {
                experiments: 1,
                candidates: 1,
                scan_bytes: 1,
                cpu_seconds: 1,
                wall_seconds: 0,
            },
            actor: "test".to_owned(),
            trace_id: "trace-wall-budget".to_owned(),
            idempotency_key: "wall-budget-run".to_owned(),
        })
        .unwrap();
    assert!(matches!(
        harness.store.create_candidate(&CreateCandidate {
            run_id: expired.id,
            factor_spec_hash: hash("expired-factor"),
            family_fingerprint: hash("expired-family"),
            plan_hash: hash("expired-plan"),
            actor: "test".to_owned(),
            trace_id: "trace-wall-candidate".to_owned(),
            idempotency_key: "wall-candidate".to_owned(),
        }),
        Err(ExperimentError::BudgetExceeded {
            resource: "wall_seconds"
        })
    ));
}

#[test]
fn opening_an_old_database_adds_run_budget_columns() {
    let workspace = tempfile::tempdir().unwrap();
    let database_path = workspace.path().join("legacy.sqlite");
    let connection = rusqlite::Connection::open(&database_path).unwrap();
    connection
        .execute_batch(
            "CREATE TABLE budgets (
                run_id TEXT PRIMARY KEY,
                total_experiments INTEGER NOT NULL,
                total_scan_bytes INTEGER NOT NULL,
                total_cpu_seconds INTEGER NOT NULL,
                reserved_experiments INTEGER NOT NULL DEFAULT 0,
                reserved_scan_bytes INTEGER NOT NULL DEFAULT 0,
                reserved_cpu_seconds INTEGER NOT NULL DEFAULT 0,
                consumed_experiments INTEGER NOT NULL DEFAULT 0,
                consumed_scan_bytes INTEGER NOT NULL DEFAULT 0,
                consumed_cpu_seconds INTEGER NOT NULL DEFAULT 0
            );",
        )
        .unwrap();
    drop(connection);
    SqliteExperimentStore::open(&database_path, workspace.path()).unwrap();
    let connection = rusqlite::Connection::open(database_path).unwrap();
    let columns = connection
        .prepare("SELECT name FROM pragma_table_info('budgets')")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<Result<std::collections::BTreeSet<_>, _>>()
        .unwrap();
    assert!(columns.contains("total_candidates"));
    assert!(columns.contains("total_wall_seconds"));
    assert!(columns.contains("consumed_candidates"));
}

#[test]
fn snapshot_set_and_factor_version_contract_fixtures_match_rust_models() {
    let snapshot_set: DataSnapshotSetManifest = serde_json::from_str(include_str!(
        "../../../fixtures/contracts/data_snapshot_set_manifest.valid.json"
    ))
    .unwrap();
    assert_eq!(
        snapshot_set.computed_hash().unwrap(),
        snapshot_set.manifest_hash
    );
    let version: crate::FactorVersion = serde_json::from_str(include_str!(
        "../../../fixtures/contracts/factor_version.valid.json"
    ))
    .unwrap();
    assert_eq!(version.version_hash, version.plan_hash);
    assert_eq!(version.state, crate::FactorVersionState::Active);
    assert!(!version.promotions.is_empty());
}

#[test]
#[allow(clippy::too_many_lines)]
fn verified_commit_closes_evidence_decision_and_invalidation_chain() {
    let harness = harness();
    let experiment = harness
        .store
        .create_experiment(
            &grant(Capability::ExperimentScreen),
            &experiment_request(&harness, EvaluationView::Exploration, "screen-commit"),
        )
        .unwrap();
    let attempt = harness
        .store
        .begin_attempt(&BeginAttempt {
            experiment_id: experiment.id,
            actor: "worker".to_owned(),
            idempotency_key: "attempt-1".to_owned(),
        })
        .unwrap();
    let values: ArrayRef = Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0]));
    let batch = RecordBatch::try_from_iter([("value", values)]).unwrap();
    let artifact = publish_factor_artifact(
        harness.workspace.path(),
        experiment.id,
        attempt.id,
        ArtifactInputs {
            snapshot_manifest_hash: harness.snapshot_manifest_hash,
            plan_hash: experiment.descriptor.plan_hash,
            split_plan_hash: experiment.descriptor.split_plan_hash,
            evaluation_plan_hash: experiment.descriptor.evaluation_plan_hash,
            simulation_policy_hash: experiment.descriptor.simulation_policy_hash,
            engine_build_id: experiment.descriptor.engine_build_id.clone(),
        },
        &batch,
    )
    .unwrap();
    let evidence = evidence();
    let mut incomplete = artifact.manifest.clone();
    incomplete.complete = false;
    assert!(
        harness
            .store
            .commit_result(&CommitResult {
                experiment_id: experiment.id,
                attempt_id: attempt.id,
                artifact_manifest: incomplete,
                evidence: evidence.clone(),
                actor: "worker".to_owned(),
            })
            .is_err()
    );
    assert_eq!(
        harness.store.get_experiment(experiment.id).unwrap().state,
        ExperimentState::Running
    );
    let succeeded = harness
        .store
        .commit_result(&CommitResult {
            experiment_id: experiment.id,
            attempt_id: attempt.id,
            artifact_manifest: artifact.manifest,
            evidence,
            actor: "worker".to_owned(),
        })
        .unwrap();
    assert_eq!(succeeded.state, ExperimentState::Succeeded);
    let evidence_id = succeeded.evidence_id.unwrap();
    assert!(harness.store.get_evidence(evidence_id).unwrap().healthy);
    let decision = harness
        .store
        .append_decision(&Decision {
            id: None,
            run_id: harness.run_id,
            candidate_id: harness.candidate_id,
            action: DecisionAction::RequestSelection,
            evidence_refs: vec![evidence_id],
            reasoning_summary: "exploration gates passed".to_owned(),
            next_hypothesis_delta: None,
            confidence: Confidence::Medium,
            actor: "agent".to_owned(),
            trace_id: "trace-decision".to_owned(),
            idempotency_key: "decision-1".to_owned(),
            created_at: None,
        })
        .unwrap();
    assert!(decision.id.is_some());
    assert_eq!(
        harness
            .store
            .invalidate_snapshot(
                harness.source_snapshot_id,
                "vendor correction",
                "operator",
                "trace-invalidation"
            )
            .unwrap(),
        1
    );
    assert!(!harness.store.get_evidence(evidence_id).unwrap().healthy);
    let rejected = harness.store.append_decision(&Decision {
        id: None,
        run_id: harness.run_id,
        candidate_id: harness.candidate_id,
        action: DecisionAction::Stop,
        evidence_refs: vec![evidence_id],
        reasoning_summary: "should not be accepted".to_owned(),
        next_hypothesis_delta: None,
        confidence: Confidence::Low,
        actor: "agent".to_owned(),
        trace_id: "trace-decision-2".to_owned(),
        idempotency_key: "decision-2".to_owned(),
        created_at: None,
    });
    assert!(matches!(
        rejected,
        Err(ExperimentError::InvalidEvidenceReference { .. })
    ));
}

fn date(value: &str) -> DateValue {
    DateValue::parse(value).unwrap()
}

fn evidence() -> fh_eval::EvidenceBundle {
    const JUNE_1_2020_UTC_NS: i64 = 1_590_969_600_000_000_000;
    let split = SplitPlan {
        schema_version: "1.0".to_owned(),
        name: "test".to_owned(),
        calendar_ref: ResourceRef::parse("calendar:test@v1").unwrap(),
        segments: SplitSegments {
            exploration: segment("2020-01-01", "2021-01-01", MetricVisibility::FullMetrics),
            selection: segment("2021-01-01", "2022-01-01", MetricVisibility::PolicyFiltered),
            locked_test: segment("2022-01-01", "2023-01-01", MetricVisibility::ReleaseSummary),
        },
        walk_forward: WalkForward {
            enabled: false,
            train_duration: TradingDays::parse("100trading_days").unwrap(),
            validation_duration: TradingDays::parse("20trading_days").unwrap(),
            step: TradingDays::parse("20trading_days").unwrap(),
        },
        purge: TradingDays::parse("1trading_days").unwrap(),
        embargo: TradingDays::parse("1trading_days").unwrap(),
    };
    let plan = EvaluationPlan {
        schema_version: "1.0".to_owned(),
        name: "test".to_owned(),
        label_spec_ref: ResourceRef::parse("label:test@v1").unwrap(),
        sample_policy: SamplePolicy {
            exclude_quality_flags: vec![],
            minimum_coverage: 1.0,
            minimum_samples: 3,
        },
        metrics: vec![MetricSpec {
            id: "rank_ic@1".to_owned(),
            group_by: vec![],
            args: BTreeMap::new(),
        }],
        robustness: None,
        hard_gates: vec![],
    };
    let mut factors = Vec::new();
    let mut labels = Vec::new();
    for instrument in 1_u32..=3 {
        let observation = TimestampNs::from_unix_nanos(JUNE_1_2020_UTC_NS + i64::from(instrument));
        factors.push(FactorObservation {
            instrument_id: u64::from(instrument),
            observation_time: observation,
            available_at: observation,
            trading_date: date("2020-06-01"),
            value: Some(f64::from(instrument)),
            is_valid: true,
            quality_flags: 0,
        });
        labels.push(LabelValue {
            instrument_id: u64::from(instrument),
            observation_time: observation,
            horizon_end: TimestampNs::from_unix_nanos(
                JUNE_1_2020_UTC_NS + i64::from(instrument) + 1,
            ),
            value_f64: Some(f64::from(instrument) * 2.0),
            price_basis: "close".to_owned(),
            is_censored: false,
            is_valid: true,
            quality_flags: 0,
        });
    }
    Evaluator
        .evaluate(
            &plan,
            &split,
            EvaluationView::Exploration,
            &factors,
            &labels,
        )
        .unwrap()
}

fn segment(start: &str, end: &str, visibility: MetricVisibility) -> SplitSegment {
    SplitSegment {
        ranges: vec![DateRange {
            start: date(start),
            end: date(end),
        }],
        visibility,
        max_family_accesses: None,
        max_total_accesses: None,
    }
}
