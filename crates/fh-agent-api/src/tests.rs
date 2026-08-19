use std::{
    collections::{BTreeMap, BTreeSet},
    str::FromStr,
};

use fh_experiment::{
    AccessLimits, BudgetAmounts, CreateRun, DataSnapshotSetManifest, DataSnapshotSetMember,
    ExperimentError, FactorVersionState, RegisterDataSnapshot, RegisterDataSnapshotSet, RunBudget,
    SqliteExperimentStore, TransitionFactorVersion,
};
use fh_policy::{Capability, PolicyConfig};
use fh_types::{ContentHash, ObjectId};
use tempfile::TempDir;

use super::*;

struct TestGateway {
    workspace: TempDir,
    gateway: ToolGateway,
    token: CapabilityToken,
    run_id: ObjectId,
    memory_path: std::path::PathBuf,
}

const HFT_BASE: i64 = 1_590_969_600_000_000_000;

fn hft_timestamp(offset: i64) -> fh_types::TimestampNs {
    fh_types::TimestampNs::from_unix_nanos(HFT_BASE + offset)
}

fn hft_replay_plan() -> HftReplayPlan {
    let sessions = vec![fh_replay::ReplaySession {
        venue: "XTEST".to_owned(),
        trading_date: 18_414,
        session_id: 1,
        phase: fh_replay::SessionPhase::Continuous,
        start: hft_timestamp(0),
        end: hft_timestamp(20_000_000_000),
        orders_allowed: true,
        trades_expected: true,
    }];
    let events = (1_u64..=10)
        .map(|sequence| {
            let offset = i64::try_from(sequence).unwrap() * 1_000_000_000;
            let bid = 10_000_000_000_i64 + i64::try_from(sequence).unwrap() * 100_000_000;
            fh_replay::ReplayEvent {
                event_time: hft_timestamp(offset),
                receive_time: Some(hft_timestamp(offset + 1_000)),
                available_at: hft_timestamp(offset + 1_000),
                trading_date: 18_414,
                venue: "XTEST".to_owned(),
                instrument_id: 1,
                channel_id: Some(1),
                sequence: Some(sequence),
                source_id: "hft-fixture".to_owned(),
                source_record_id: Some(format!("quote-{sequence}")),
                quality_flags: 0,
                event: fh_replay::MarketEvent::Quote(fh_replay::QuoteEvent {
                    bid_price_units: Some(bid),
                    bid_quantity_units: Some(100),
                    ask_price_units: Some(bid + 200_000_000),
                    ask_quantity_units: Some(100),
                    quote_condition: fh_replay::QuoteCondition::Normal,
                }),
            }
        })
        .collect();
    HftReplayPlan {
        resource_ref: "replay:l1_conformance@v1".to_owned(),
        replay_policy: fh_replay::ReplayPolicy {
            schema_version: "1.0".to_owned(),
            late_data_policy: fh_ir::LateDataPolicy::Reject,
            watermark_ns: None,
            duplicate_policy: fh_replay::DuplicatePolicy::Reject,
            gap_policy: fh_replay::GapPolicy::Reject,
            outside_session_policy: fh_replay::OutsideSessionPolicy::Reject,
            feed_latency_ns: 2_000,
            decision_latency_ns: 3_000,
            stale_quote_ns: 5_000_000_000,
            reset_on_session: true,
            windows: BTreeMap::new(),
        },
        sessions,
        events,
        label_spec: fh_labels::LabelSpec {
            schema_version: "1.0".to_owned(),
            name: "mid_return_1_event".to_owned(),
            clock: fh_labels::LabelClock::Event,
            observation_price: fh_labels::PriceBasis::Mid,
            horizon: fh_labels::LabelHorizon::EventCount { count: 1 },
            target_price: fh_labels::PriceBasis::Mid,
            return_kind: fh_labels::ReturnKind::Simple,
            session_crossing: fh_labels::SessionCrossing::Invalidate,
            censor_policy: fh_labels::CensorPolicy::MarkInvalid,
            minimum_quote_age: fh_ir::DurationValue::from_nanos(0).unwrap(),
        },
        label_direction: None,
        minimum_label_coverage: 0.5,
        minimum_absolute_correlation: 0.0,
        minimum_quality_rate: 1.0,
        split_plan_hash: ContentHash::digest(b"hft-split"),
        engine_build_id: "hft-replay-test".to_owned(),
        reserve: BudgetAmounts {
            experiments: 1,
            scan_bytes: 200,
            cpu_seconds: 2,
        },
    }
}

fn repository_root() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn information_source(snapshot_set_id: ObjectId) -> InformationSummarySource {
    let event = fh_data::InformationEvent {
        domain: fh_data::InformationDomain::News,
        event_id: "news-1".to_owned(),
        revision_seq: 1,
        source_id: "exchange".to_owned(),
        source_record_id: "exchange-news-1".to_owned(),
        published_at: hft_timestamp(1_000),
        received_at: hft_timestamp(2_000),
        available_at: hft_timestamp(3_000),
        effective_from: None,
        effective_to: None,
        status: fh_data::InformationEventStatus::Published,
        category: "earnings".to_owned(),
        language: Some("zh".to_owned()),
        jurisdiction: Some("CN".to_owned()),
        authority: None,
        headline: Some("fixture headline".to_owned()),
        content_hash: ContentHash::digest(b"fixture news content"),
        dedup_cluster_id: "cluster-1".to_owned(),
        quality_flags: 0,
    };
    let link = fh_data::EventEntityLink {
        domain: fh_data::InformationDomain::News,
        event_id: event.event_id.clone(),
        event_revision_seq: 1,
        instrument_id: Some(1),
        entity_ref: "instrument:1".to_owned(),
        relation: "subject".to_owned(),
        confidence_ppm: 1_000_000,
        available_at: hft_timestamp(4_000),
        linker_ref: "linker@1".to_owned(),
        linker_hash: ContentHash::digest(b"linker"),
    };
    let events = vec![event];
    let links = vec![link];
    let event_store_hash =
        fh_data::InformationEventStore::new(events.clone(), links.clone(), Vec::new())
            .unwrap()
            .content_hash();
    InformationSummarySource {
        plan: InformationSummaryPlan {
            resource_ref: "information-summary:fixture@v1".to_owned(),
            snapshot_set_id,
            event_store_hash,
            query: fh_data::EventQuery {
                decision_time: hft_timestamp(10_000),
                published_start: None,
                published_end: None,
                domains: vec![fh_data::InformationDomain::News],
                categories: Vec::new(),
                source_ids: Vec::new(),
                instrument_ids: Vec::new(),
                entity_refs: Vec::new(),
                include_retracted: false,
                limit: 100,
            },
        },
        events,
        links,
        signals: Vec::new(),
    }
}

fn hft_simulation_plan(replay: &HftReplayPlan) -> HftSimulationPlan {
    HftSimulationPlan {
        resource_ref: "simulation:l1_conformance@v1".to_owned(),
        replay_plan_ref: replay.resource_ref.clone(),
        simulation_policy: fh_sim::SimulationPolicy {
            schema_version: "1.0".to_owned(),
            replay_configuration_hash: replay.replay_configuration_hash().unwrap(),
            order_entry_latency_ns: 1_000,
            cancel_latency_ns: 1_000,
            minimum_resting_ns: 0,
            stale_quote_ns: 5_000_000_000,
            fee_schedule: fh_sim::FeeSchedule {
                maker_numerator: 0,
                taker_numerator: 1,
                denominator: 10_000,
                minimum_fee_units: 0,
            },
            fill_model: fh_sim::FillModel::TouchConservative,
            max_participation_bps: 10_000,
            allow_partial_fills: true,
            cancel_at_session_end: true,
            lot_size_units: 1,
            adverse_selection_horizon_ns: 1_000_000_000,
            capital_base_notional_units: 1_000_000_000_000,
        },
        signal_orders: SignalOrderPolicy {
            absolute_signal_threshold: 0.0,
            quantity_units: 10,
            maximum_orders: 3,
            time_in_force: fh_sim::TimeInForce::Day,
        },
        minimum_fill_ratio: 1.0,
        maximum_turnover: 10.0,
        maximum_fee_rate: 1.0,
        maximum_slippage_bps: 10_000.0,
        maximum_adverse_selection_bps: 10_000.0,
        minimum_capacity_notional_units: 1,
        split_plan_hash: ContentHash::digest(b"hft-split"),
        engine_build_id: "hft-simulation-test".to_owned(),
        reserve: BudgetAmounts {
            experiments: 1,
            scan_bytes: 500,
            cpu_seconds: 3,
        },
    }
}

#[allow(clippy::too_many_lines)]
fn setup(max_experiments: u64) -> TestGateway {
    setup_with_run_limits(max_experiments, 100, 3_600)
}

#[allow(clippy::too_many_lines)]
fn setup_with_run_limits(
    max_experiments: u64,
    max_candidates: u64,
    max_wall_seconds: u64,
) -> TestGateway {
    let workspace = tempfile::tempdir().unwrap();
    let store =
        SqliteExperimentStore::open(workspace.path().join("metadata.sqlite"), workspace.path())
            .unwrap();
    let materialized = fh_data::materialize_golden_fixtures(
        &repository_root().join("fixtures/market"),
        workspace.path(),
    )
    .unwrap();
    let mut members = Vec::new();
    for dataset in materialized.datasets {
        let manifest = fh_data::load_manifest(&dataset.manifest_path).unwrap();
        store
            .register_data_snapshot(&RegisterDataSnapshot {
                manifest: manifest.clone(),
                actor: "test".to_owned(),
                trace_id: "test-snapshot".to_owned(),
                idempotency_key: format!("snapshot:{}", manifest.snapshot_id),
            })
            .unwrap();
        members.push(DataSnapshotSetMember {
            dataset_ref: manifest.dataset_ref,
            snapshot_id: manifest.snapshot_id,
            manifest_hash: manifest.manifest_hash.unwrap(),
        });
    }
    let snapshot_manifest = DataSnapshotSetManifest::new(ObjectId::new(), members).unwrap();
    let snapshot_id = snapshot_manifest.snapshot_id;
    store
        .register_data_snapshot_set(&RegisterDataSnapshotSet {
            manifest: snapshot_manifest,
            actor: "test".to_owned(),
            trace_id: "test-snapshot-set".to_owned(),
            idempotency_key: "snapshot-set".to_owned(),
        })
        .unwrap();
    let run = store
        .create_run(&CreateRun {
            objective_hash: ContentHash::digest(b"objective"),
            policy_hash: ContentHash::digest(b"policy"),
            snapshot_id,
            budget: RunBudget {
                experiments: max_experiments,
                candidates: max_candidates,
                scan_bytes: 10_000,
                cpu_seconds: 100,
                wall_seconds: max_wall_seconds,
            },
            actor: "test".to_owned(),
            trace_id: "test-run".to_owned(),
            idempotency_key: "test-run".to_owned(),
        })
        .unwrap();
    let capabilities = BTreeSet::from([
        Capability::ResearchGetContext,
        Capability::CatalogReadSummary,
        Capability::MemorySearch,
        Capability::CandidateCompile,
        Capability::MiningOptimize,
        Capability::MiningAnalyze,
        Capability::MiningFitModel,
        Capability::HftReplay,
        Capability::HftSimulate,
        Capability::ExperimentScreen,
        Capability::ExperimentSelection,
        Capability::ExperimentLockedTest,
        Capability::CandidateDecide,
        Capability::ReportGenerate,
    ]);
    let policy = PolicyEngine::new(PolicyConfig {
        policy_hash: ContentHash::digest(b"policy"),
        capabilities: capabilities.clone(),
        selection: AccessLimits {
            max_family_accesses: Some(1),
            max_total_accesses: Some(2),
        },
        locked_test: AccessLimits {
            max_family_accesses: Some(1),
            max_total_accesses: Some(1),
        },
    });
    let token = policy.mint(run.id, &capabilities).unwrap();
    let memory_path = workspace.path().join("memory.sqlite");
    let memory = ResearchMemory::open(&memory_path).unwrap();
    let plans = [
        ("screen:default@v1", EvaluationView::Exploration),
        ("selection:default@v1", EvaluationView::Selection),
        ("locked:default@v1", EvaluationView::LockedTest),
    ]
    .into_iter()
    .map(|(reference, view)| ScreenPlan {
        resource_ref: reference.to_owned(),
        view,
        split_plan_hash: ContentHash::digest(b"split"),
        evaluation_plan_hash: ContentHash::digest(b"evaluation"),
        simulation_policy_hash: None,
        engine_build_id: "test-engine".to_owned(),
        reserve: BudgetAmounts {
            experiments: 1,
            scan_bytes: 100,
            cpu_seconds: 1,
        },
    })
    .collect();
    let replay_plan = hft_replay_plan();
    let simulation_plan = hft_simulation_plan(&replay_plan);
    let gateway = ToolGateway::new(store, policy, memory, plans)
        .unwrap()
        .with_novelty_plan(NoveltyPlan {
            resource_ref: "novelty:default@v1".to_owned(),
            threshold: 0.8,
            minimum_novelty: 0.0,
            residual_ridge_lambda: 0.1,
            evaluation_plan_hash: ContentHash::digest(b"novelty-evaluation"),
            engine_build_id: "test-novelty-engine".to_owned(),
            reserve: BudgetAmounts {
                experiments: 1,
                scan_bytes: 10,
                cpu_seconds: 1,
            },
        })
        .unwrap()
        .with_model_plan(ModelPlan {
            resource_ref: "model:ridge@v1".to_owned(),
            method: fh_mining::CombinationMethod::Ridge { lambda: 0.1 },
            preprocessing: fh_mining::PreprocessPlan {
                zscore: true,
                clip_stddevs: Some(5.0),
                missing: fh_mining::MissingPolicy::Mean,
            },
            cost_bps: 5.0,
            maximum_turnover: 1_000_000_000_000.0,
            maximum_cost: 1_000_000_000_000.0,
            minimum_training_correlation: -1.0,
            evaluation_plan_hash: ContentHash::digest(b"model-evaluation"),
            engine_build_id: "test-model-engine".to_owned(),
            reserve: BudgetAmounts {
                experiments: 1,
                scan_bytes: 10,
                cpu_seconds: 1,
            },
        })
        .unwrap()
        .with_hft_replay_plan(replay_plan)
        .unwrap()
        .with_hft_simulation_plan(simulation_plan)
        .unwrap()
        .with_information_summary_source(information_source(snapshot_id))
        .unwrap();
    TestGateway {
        workspace,
        gateway,
        token,
        run_id: run.id,
        memory_path,
    }
}

#[test]
fn information_summary_is_plan_only_snapshot_bound_and_raw_text_free() {
    let test = setup(2);
    let response = test
        .gateway
        .call(
            "information.summary",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "summary_plan_ref": "information-summary:fixture@v1"
            })
            .to_string(),
        )
        .unwrap();
    assert_eq!(response["summary"]["visible_event_count"], 1);
    assert_eq!(response["summary"]["by_domain"]["news"], 1);
    assert!(response.get("events").is_none());

    let injected = test.gateway.call(
        "information.summary",
        &test.token,
        &serde_json::json!({
            "api_version": "1.0",
            "run_id": test.run_id,
            "summary_plan_ref": "information-summary:fixture@v1",
            "published_start": "2026-01-01T00:00:00Z"
        })
        .to_string(),
    );
    assert!(matches!(injected, Err(GatewayError::Json(_))));
}

fn factor_spec(name: &str) -> Value {
    let mut value: Value = serde_json::from_str(include_str!(
        "../../../fixtures/contracts/factor_spec.valid.json"
    ))
    .unwrap();
    value["name"] = Value::String(name.to_owned());
    value
}

fn hft_factor_spec() -> Value {
    serde_json::json!({
        "schema_version": "1.0",
        "name": "l1_mid_level",
        "namespace": "research.hft",
        "description": "L1 midpoint used to exercise batch/stream conformance.",
        "origin": {
            "kind": "agent",
            "research_run_id": "0198f2ab-1234-7abc-8def-1234567890ab"
        },
        "hypothesis_ref": "0198f2ab-1234-7abc-8def-1234567890ac",
        "clock": {
            "kind": "event",
            "event_types": ["quote"],
            "emit": {"kind": "each_event"}
        },
        "inputs": [{
            "alias": "quotes",
            "dataset_ref": "dataset:quotes@v1",
            "fields": [
                "instrument_id", "event_time", "available_at",
                "bid_price_units", "ask_price_units"
            ]
        }],
        "parameters": {},
        "expression": {
            "root": "mid",
            "nodes": [
                {"id": "bid", "op": "input@1", "args": {"source": "quotes", "field": "bid_price_units"}},
                {"id": "ask", "op": "input@1", "args": {"source": "quotes", "field": "ask_price_units"}},
                {"id": "mid", "op": "mid@1", "inputs": ["bid", "ask"], "args": {}}
            ]
        },
        "availability": {"decision_delay": "0ns", "late_data_policy": "reject"},
        "null_policy": "propagate",
        "warmup": {"min_observations": 1},
        "output": {
            "name": "value",
            "dtype": "float64",
            "unit": "price",
            "domain": "per_instrument"
        },
        "resource_limits": {"max_nodes": 16, "max_state_bytes_per_instrument": 1024},
        "tags": ["hft", "l1", "mid"]
    })
}

fn compile_request(run_id: ObjectId, name: &str, key: &str) -> Value {
    serde_json::json!({
        "api_version": "1.0",
        "run_id": run_id,
        "hypothesis": {
            "mechanism": "medium-term continuation",
            "expected_sign": "positive",
            "horizon": "20d",
            "regime": ["liquid"],
            "falsification": "rank IC is non-positive",
            "mechanism_tags": ["momentum"]
        },
        "factor_spec": factor_spec(name),
        "idempotency_key": key
    })
}

fn completed_halving_study(test: &TestGateway, key: &str) -> Value {
    let factor_name = key.replace('-', "_");
    let optimized = test
        .gateway
        .call(
            "mining.optimize",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "base_factor_spec": factor_spec(&format!("{factor_name}_base")),
                "search_plan": {
                    "schema_version": "1.0",
                    "strategy": {
                        "kind": "successive_halving",
                        "seed": 17,
                        "reduction_factor": 2,
                        "min_resource": 1,
                        "max_resource": 2
                    },
                    "domains": {"periods": {"type": "int", "values": [1, 2, 3, 5]}},
                    "max_trials": 4
                },
                "screen_plan_ref": "screen:default@v1",
                "idempotency_key": format!("{key}-study")
            })
            .to_string(),
        )
        .unwrap();
    let mut latest = Value::Null;
    for rung in 0..=1 {
        latest = test
            .gateway
            .call(
                "mining.advance",
                &test.token,
                &serde_json::json!({
                    "api_version": "1.0",
                    "run_id": test.run_id,
                    "study_id": optimized["study"]["id"],
                    "expected_current_rung": rung,
                    "screen_plan_ref": "screen:default@v1",
                    "idempotency_key": format!("{key}-advance-{rung}")
                })
                .to_string(),
            )
            .unwrap();
    }
    latest
}

#[test]
fn strict_tools_reject_path_sql_date_and_inline_split_injection() {
    let test = setup(5);
    let malicious = serde_json::json!({
        "api_version": "1.0",
        "run_id": test.run_id,
        "candidate_id": ObjectId::new(),
        "screen_plan_ref": "screen:default@v1",
        "idempotency_key": "attack",
        "path": "/private/locked-test.parquet",
        "sql": "SELECT * FROM locked_test",
        "date_range": ["2030-01-01", "2031-01-01"],
        "split": {"kind": "locked_test"}
    });
    assert!(matches!(
        test.gateway
            .call("experiment.screen", &test.token, &malicious.to_string()),
        Err(GatewayError::Json(_))
    ));
}

#[test]
fn optimizer_tool_is_typed_seeded_and_rejects_path_injection() {
    let test = setup(5);
    let request = serde_json::json!({
        "api_version": "1.0",
        "run_id": test.run_id,
        "base_factor_spec": factor_spec("optimizer_base"),
        "search_plan": {
            "schema_version": "1.0",
            "strategy": {"kind": "random", "seed": 42},
            "domains": {"periods": {"type": "int", "values": [5, 10, 20, 60]}},
            "max_trials": 2
        },
        "screen_plan_ref": "screen:default@v1",
        "idempotency_key": "optimizer-study-1"
    });
    let first = test
        .gateway
        .call("mining.optimize", &test.token, &request.to_string())
        .unwrap();
    let second = test
        .gateway
        .call("mining.optimize", &test.token, &request.to_string())
        .unwrap();
    assert_eq!(first, second);
    assert_eq!(first["trials"].as_array().unwrap().len(), 2);
    assert!(
        first["trials"]
            .as_array()
            .unwrap()
            .iter()
            .all(|trial| trial["trial"]["family_fingerprint"] == first["family_fingerprint"])
    );
    assert_eq!(first["budget"]["reserved"]["experiments"], 2);

    let mut malicious = request;
    malicious["path"] = Value::String("/private/locked-test.parquet".to_owned());
    assert!(matches!(
        test.gateway
            .call("mining.optimize", &test.token, &malicious.to_string()),
        Err(GatewayError::Json(_))
    ));
}

#[test]
fn optimizer_persists_unscheduled_trials_when_budget_is_exhausted() {
    let mut test = setup(2);
    test.gateway = test
        .gateway
        .with_conformance_executor(test.workspace.path());
    let result = test
        .gateway
        .call(
            "mining.optimize",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "base_factor_spec": factor_spec("budget_limited_optimizer"),
                "search_plan": {
                    "schema_version": "1.0",
                    "strategy": {"kind": "grid"},
                    "domains": {"periods": {"type": "int", "values": [1, 2, 3, 5]}},
                    "max_trials": 4
                },
                "screen_plan_ref": "screen:default@v1",
                "idempotency_key": "budget-limited-study"
            })
            .to_string(),
        )
        .unwrap();
    assert_eq!(result["study"]["state"], "budget_exhausted");
    assert_eq!(result["trials"].as_array().unwrap().len(), 4);
    assert_eq!(result["budget"]["consumed"]["experiments"], 2);
    assert_eq!(
        result["trials"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|trial| trial["state"] == "succeeded")
            .count(),
        2
    );
    assert_eq!(
        result["trials"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|trial| matches!(trial["state"].as_str(), Some("planned" | "candidate_ready")))
            .count(),
        2
    );
}

#[test]
fn optimizer_stops_compiling_when_candidate_budget_is_exhausted() {
    let mut test = setup_with_run_limits(10, 2, 3_600);
    test.gateway = test
        .gateway
        .with_conformance_executor(test.workspace.path());
    let result = test
        .gateway
        .call(
            "mining.optimize",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "base_factor_spec": factor_spec("candidate_budget_optimizer"),
                "search_plan": {
                    "schema_version": "1.0",
                    "strategy": {"kind": "grid"},
                    "domains": {"periods": {"type": "int", "values": [1, 2, 3, 5]}},
                    "max_trials": 4
                },
                "screen_plan_ref": "screen:default@v1",
                "idempotency_key": "candidate-budget-study"
            })
            .to_string(),
        )
        .unwrap();
    assert_eq!(result["study"]["state"], "budget_exhausted");
    assert_eq!(result["trials"].as_array().unwrap().len(), 4);
    assert_eq!(result["budget"]["consumed"]["candidates"], 2);
    assert_eq!(
        result["trials"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|trial| !trial["candidate_id"].is_null())
            .count(),
        2
    );
}

#[test]
fn optimizer_trials_persist_execute_and_advance_from_evidence() {
    let mut test = setup(10);
    test.gateway = test
        .gateway
        .with_conformance_executor(test.workspace.path());
    let optimize = serde_json::json!({
        "api_version": "1.0",
        "run_id": test.run_id,
        "base_factor_spec": factor_spec("halving_base"),
        "search_plan": {
            "schema_version": "1.0",
            "strategy": {
                "kind": "successive_halving",
                "seed": 7,
                "reduction_factor": 2,
                "min_resource": 1,
                "max_resource": 2
            },
            "domains": {"periods": {"type": "int", "values": [1, 2, 3, 5]}},
            "max_trials": 4
        },
        "screen_plan_ref": "screen:default@v1",
        "idempotency_key": "halving-study-1"
    });
    let first = test
        .gateway
        .call("mining.optimize", &test.token, &optimize.to_string())
        .unwrap();
    assert_eq!(first["study"]["state"], "awaiting_evidence");
    assert_eq!(first["budget"]["consumed"]["experiments"], 4);
    assert!(first["trials"].as_array().unwrap().iter().all(|trial| {
        trial["state"] == "succeeded"
            && trial["evidence_id"].is_string()
            && trial["objective_value"].is_number()
    }));

    let advance = serde_json::json!({
        "api_version": "1.0",
        "run_id": test.run_id,
        "study_id": first["study"]["id"],
        "expected_current_rung": 0,
        "screen_plan_ref": "screen:default@v1",
        "idempotency_key": "halving-advance-0"
    });
    let second = test
        .gateway
        .call("mining.advance", &test.token, &advance.to_string())
        .unwrap();
    assert_eq!(second["study"]["current_rung"], 1);
    assert_eq!(second["study"]["state"], "awaiting_evidence");
    assert_eq!(second["trials"].as_array().unwrap().len(), 6);
    assert_eq!(second["budget"]["consumed"]["experiments"], 6);
    let repeated = test
        .gateway
        .call("mining.advance", &test.token, &advance.to_string())
        .unwrap();
    assert_eq!(second, repeated);

    let finish = serde_json::json!({
        "api_version": "1.0",
        "run_id": test.run_id,
        "study_id": first["study"]["id"],
        "expected_current_rung": 1,
        "screen_plan_ref": "screen:default@v1",
        "idempotency_key": "halving-advance-1"
    });
    let completed = test
        .gateway
        .call("mining.advance", &test.token, &finish.to_string())
        .unwrap();
    assert_eq!(completed["study"]["state"], "completed");

    let reopened = SqliteExperimentStore::open(
        test.workspace.path().join("metadata.sqlite"),
        test.workspace.path(),
    )
    .unwrap();
    let studies = reopened.mining_studies_for_run(test.run_id).unwrap();
    assert_eq!(studies.len(), 1);
    assert_eq!(studies[0].state, fh_experiment::MiningStudyState::Completed);
    assert_eq!(reopened.mining_trials(studies[0].id).unwrap().len(), 6);
}

#[test]
fn novelty_tool_reads_verified_final_rung_artifacts_and_commits_evidence() {
    let mut test = setup(12);
    test.gateway = test
        .gateway
        .with_conformance_executor(test.workspace.path());
    let optimized = test
        .gateway
        .call(
            "mining.optimize",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "base_factor_spec": factor_spec("novelty_base"),
                "search_plan": {
                    "schema_version": "1.0",
                    "strategy": {
                        "kind": "successive_halving",
                        "seed": 11,
                        "reduction_factor": 2,
                        "min_resource": 1,
                        "max_resource": 2
                    },
                    "domains": {"periods": {"type": "int", "values": [1, 2, 3, 5]}},
                    "max_trials": 4
                },
                "screen_plan_ref": "screen:default@v1",
                "idempotency_key": "novelty-study"
            })
            .to_string(),
        )
        .unwrap();
    for (rung, key) in [(0, "novelty-advance-0"), (1, "novelty-advance-1")] {
        test.gateway
            .call(
                "mining.advance",
                &test.token,
                &serde_json::json!({
                    "api_version": "1.0",
                    "run_id": test.run_id,
                    "study_id": optimized["study"]["id"],
                    "expected_current_rung": rung,
                    "screen_plan_ref": "screen:default@v1",
                    "idempotency_key": key
                })
                .to_string(),
            )
            .unwrap();
    }
    let request = serde_json::json!({
        "api_version": "1.0",
        "run_id": test.run_id,
        "study_id": optimized["study"]["id"],
        "novelty_plan_ref": "novelty:default@v1",
        "idempotency_key": "novelty-analysis"
    });
    let analyzed = test
        .gateway
        .call("mining.analyze_novelty", &test.token, &request.to_string())
        .unwrap();
    let repeated = test
        .gateway
        .call("mining.analyze_novelty", &test.token, &request.to_string())
        .unwrap();
    assert_eq!(analyzed, repeated);
    assert_eq!(analyzed["analyzed_rung"], 1);
    assert_eq!(analyzed["row_count"], 90);
    assert_eq!(analyzed["evidence"].as_array().unwrap().len(), 2);
    assert!(analyzed.get("series").is_none());
    assert!(analyzed["evidence"].as_array().unwrap().iter().all(|item| {
        item["evidence_id"].is_string() && item["artifact_manifest_hash"].is_string()
    }));

    let mut injected = request;
    injected["factor_series"] = serde_json::json!([1.0, 2.0, 3.0]);
    assert!(matches!(
        test.gateway
            .call("mining.analyze_novelty", &test.token, &injected.to_string()),
        Err(GatewayError::Json(_))
    ));
}

#[test]
#[allow(clippy::too_many_lines)]
fn model_tool_fits_from_verified_labels_and_publishes_cost_evidence() {
    let mut test = setup(10);
    test.gateway = test
        .gateway
        .with_conformance_executor(test.workspace.path());
    let completed = completed_halving_study(&test, "model-fit");
    assert_eq!(completed["study"]["state"], "completed");
    test.gateway
        .call(
            "mining.analyze_novelty",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "study_id": completed["study"]["id"],
                "novelty_plan_ref": "novelty:default@v1",
                "idempotency_key": "model-fit-novelty"
            })
            .to_string(),
        )
        .unwrap();
    let request = serde_json::json!({
        "api_version": "1.0",
        "run_id": test.run_id,
        "study_id": completed["study"]["id"],
        "model_plan_ref": "model:ridge@v1",
        "idempotency_key": "fit-ridge-model"
    });
    let fitted = test
        .gateway
        .call("mining.fit_model", &test.token, &request.to_string())
        .unwrap();
    let repeated = test
        .gateway
        .call("mining.fit_model", &test.token, &request.to_string())
        .unwrap();
    assert_eq!(fitted, repeated);
    assert_eq!(fitted["component_factor_ids"].as_array().unwrap().len(), 2);
    assert!(fitted["model_hash"].is_string());
    assert!(fitted["evidence_id"].is_string());
    assert!(fitted["turnover"].is_number());
    assert!(fitted["estimated_cost"].is_number());
    assert!(fitted.get("rows").is_none());

    let candidate_id = ObjectId::from_str(fitted["candidate_id"].as_str().unwrap()).unwrap();
    let experiment_id = ObjectId::from_str(fitted["experiment_id"].as_str().unwrap()).unwrap();
    let reopened = SqliteExperimentStore::open(
        test.workspace.path().join("metadata.sqlite"),
        test.workspace.path(),
    )
    .unwrap();
    let registered = reopened.model_candidate(candidate_id).unwrap().unwrap();
    assert_eq!(
        registered.model.model_hash.to_string(),
        fitted["model_hash"]
    );
    assert_eq!(registered.components.len(), 2);
    let manifest = reopened.verified_artifact_manifest(experiment_id).unwrap();
    assert!(
        manifest
            .outputs
            .iter()
            .any(|output| output.role == "model_artifact")
    );
    assert!(
        manifest
            .outputs
            .iter()
            .any(|output| output.role == "combination_evaluation")
    );

    let selected = test
        .gateway
        .call(
            "experiment.evaluate",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "candidate_id": fitted["candidate_id"],
                "level": "selection",
                "evidence_refs": [fitted["evidence_id"]],
                "reason": "verified novelty, training, turnover, and cost gates passed",
                "idempotency_key": "model-selection"
            })
            .to_string(),
        )
        .unwrap();
    assert_eq!(selected["state"], "succeeded");
    let context = test
        .gateway
        .call(
            "research.get_context",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id
            })
            .to_string(),
        )
        .unwrap();
    let promotion_request = |evidence_refs: Value, key: &str| {
        serde_json::json!({
            "api_version": "1.0",
            "run_id": test.run_id,
            "candidate_id": fitted["candidate_id"],
            "action": "request_promotion",
            "evidence_refs": evidence_refs,
            "reasoning_summary": "combination passed governed model and selection gates",
            "next_hypothesis_delta": null,
            "confidence": "high",
            "agent_round": 5,
            "context_digest": context["context_digest"],
            "no_improvement_rounds": 0,
            "idempotency_key": key
        })
    };
    assert!(matches!(
        test.gateway.call(
            "candidate.decide",
            &test.token,
            &promotion_request(
                serde_json::json!([selected["evidence_id"]]),
                "model-promotion-missing-cost"
            )
            .to_string()
        ),
        Err(GatewayError::PromotionEvidenceRequired)
    ));
    let promoted = test
        .gateway
        .call(
            "candidate.decide",
            &test.token,
            &promotion_request(
                serde_json::json!([fitted["evidence_id"], selected["evidence_id"]]),
                "model-promotion",
            )
            .to_string(),
        )
        .unwrap();
    assert_eq!(promoted["action"], "request_promotion");

    let mut injected = request;
    injected["features"] = serde_json::json!([[1.0, 2.0]]);
    assert!(matches!(
        test.gateway
            .call("mining.fit_model", &test.token, &injected.to_string()),
        Err(GatewayError::Json(_))
    ));
}

#[test]
fn compile_surfaces_duplicate_family_memory_and_budget_stops_new_screen() {
    let test = setup(1);
    let first = test
        .gateway
        .call(
            "candidate.compile",
            &test.token,
            &compile_request(test.run_id, "momentum_a", "compile-a").to_string(),
        )
        .unwrap();
    let mut second_request = compile_request(test.run_id, "momentum_b", "compile-b");
    second_request["factor_spec"]["parameters"]["periods"]["value"] = Value::from(60);
    let second = test
        .gateway
        .call(
            "candidate.compile",
            &test.token,
            &second_request.to_string(),
        )
        .unwrap();
    assert_eq!(first["family_fingerprint"], second["family_fingerprint"]);
    assert!(!second["similar_candidates"].as_array().unwrap().is_empty());

    let screen = |candidate_id: &Value, key: &str| {
        serde_json::json!({
            "api_version": "1.0",
            "run_id": test.run_id,
            "candidate_id": candidate_id,
            "screen_plan_ref": "screen:default@v1",
            "idempotency_key": key
        })
    };
    test.gateway
        .call(
            "experiment.screen",
            &test.token,
            &screen(&first["candidate_id"], "screen-a").to_string(),
        )
        .unwrap();
    let exhausted = test.gateway.call(
        "experiment.screen",
        &test.token,
        &screen(&second["candidate_id"], "screen-b").to_string(),
    );
    assert!(matches!(
        exhausted,
        Err(GatewayError::Experiment(ExperimentError::BudgetExceeded {
            resource: "experiments"
        }))
    ));
}

#[test]
fn checkpoint_survives_gateway_restart_and_cannot_be_rewound() {
    let test = setup(2);
    let context = test
        .gateway
        .call(
            "research.get_context",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "focus": ["budget", "recent_failures"]
            })
            .to_string(),
        )
        .unwrap();
    let checkpoint = serde_json::json!({
        "api_version": "1.0",
        "run_id": test.run_id,
        "round": 3,
        "context_digest": context["context_digest"],
        "last_decision_id": null,
        "no_improvement_rounds": 2,
        "state": "running"
    });
    test.gateway
        .call("research.checkpoint", &test.token, &checkpoint.to_string())
        .unwrap();
    let reopened = ResearchMemory::open(&test.memory_path).unwrap();
    assert_eq!(reopened.checkpoint(test.run_id).unwrap().unwrap().round, 3);
    reopened
        .save_checkpoint(
            test.run_id,
            2,
            ContentHash::digest(b"stale"),
            None,
            0,
            "running",
        )
        .unwrap();
    assert_eq!(reopened.checkpoint(test.run_id).unwrap().unwrap().round, 3);
}

#[test]
fn locked_test_limit_is_shared_by_renamed_candidate_variants() {
    let test = setup(5);
    let first = test
        .gateway
        .call(
            "candidate.compile",
            &test.token,
            &compile_request(test.run_id, "locked_variant_a", "locked-compile-a").to_string(),
        )
        .unwrap();
    let second = test
        .gateway
        .call(
            "candidate.compile",
            &test.token,
            &compile_request(test.run_id, "locked_variant_b", "locked-compile-b").to_string(),
        )
        .unwrap();
    let first_id = ObjectId::from_str(first["candidate_id"].as_str().unwrap()).unwrap();
    let second_id = ObjectId::from_str(second["candidate_id"].as_str().unwrap()).unwrap();
    let plan = test.gateway.plan("locked:default@v1").unwrap();
    test.gateway
        .create_experiment(
            &test.token,
            test.run_id,
            first_id,
            plan,
            "locked-experiment-a",
        )
        .unwrap();
    let bypass = test.gateway.create_experiment(
        &test.token,
        test.run_id,
        second_id,
        plan,
        "locked-experiment-b",
    );
    assert!(matches!(
        bypass,
        Err(GatewayError::Experiment(
            ExperimentError::SplitAccessExceeded {
                view: "locked_test"
            }
        ))
    ));
}

#[test]
#[allow(clippy::too_many_lines)]
fn offline_conformance_executor_closes_agent_evidence_decision_loop() {
    let mut test = setup(3);
    test.gateway = test
        .gateway
        .clone()
        .with_conformance_executor(test.workspace.path());
    let compiled = test
        .gateway
        .call(
            "candidate.compile",
            &test.token,
            &compile_request(test.run_id, "conformance_factor", "conformance-compile").to_string(),
        )
        .unwrap();
    let screened = test
        .gateway
        .call(
            "experiment.screen",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "candidate_id": compiled["candidate_id"],
                "screen_plan_ref": "screen:default@v1",
                "idempotency_key": "conformance-screen"
            })
            .to_string(),
        )
        .unwrap();
    assert_eq!(screened["state"], "succeeded");
    let context = test
        .gateway
        .call(
            "research.get_context",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id
            })
            .to_string(),
        )
        .unwrap();
    let decision = test
        .gateway
        .call(
            "candidate.decide",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "candidate_id": compiled["candidate_id"],
                "action": "request_selection",
                "evidence_refs": [screened["evidence_id"]],
                "reasoning_summary": "conformance rank IC gate passed",
                "next_hypothesis_delta": null,
                "confidence": "high",
                "agent_round": 2,
                "context_digest": context["context_digest"],
                "no_improvement_rounds": 0,
                "idempotency_key": "conformance-decision"
            })
            .to_string(),
        )
        .unwrap();
    assert_eq!(decision["action"], "request_selection");
    let selected = test
        .gateway
        .call(
            "experiment.evaluate",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "candidate_id": compiled["candidate_id"],
                "level": "selection",
                "evidence_refs": [screened["evidence_id"]],
                "reason": "exploration gate passed",
                "idempotency_key": "conformance-selection"
            })
            .to_string(),
        )
        .unwrap();
    assert_eq!(selected["state"], "succeeded");
    let selection_context = test
        .gateway
        .call(
            "research.get_context",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id
            })
            .to_string(),
        )
        .unwrap();
    let promotion = test
        .gateway
        .call(
            "candidate.decide",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "candidate_id": compiled["candidate_id"],
                "action": "request_promotion",
                "evidence_refs": [selected["evidence_id"]],
                "reasoning_summary": "selection Evidence passed promotion gates",
                "next_hypothesis_delta": null,
                "confidence": "high",
                "agent_round": 4,
                "context_digest": selection_context["context_digest"],
                "no_improvement_rounds": 0,
                "idempotency_key": "conformance-promotion"
            })
            .to_string(),
        )
        .unwrap();
    assert_eq!(promotion["action"], "request_promotion");
    assert_eq!(promotion["factor_version"]["state"], "active");
    assert_eq!(
        promotion["factor_version"]["version_hash"],
        compiled["plan_hash"]
    );
    assert_eq!(
        promotion["factor_version"]["promotions"][0]["candidate_id"],
        compiled["candidate_id"]
    );
    let promoted_candidate = test
        .gateway
        .store
        .get_candidate(serde_json::from_value(compiled["candidate_id"].clone()).unwrap())
        .unwrap();
    assert_eq!(
        promoted_candidate.state,
        fh_experiment::CandidateState::Promoted
    );
    let factor_version_id =
        serde_json::from_value(promotion["factor_version"]["id"].clone()).unwrap();
    let snapshot_set_id = test.gateway.store.get_run(test.run_id).unwrap().snapshot_id;
    let snapshot_id = test
        .gateway
        .store
        .get_data_snapshot_set(snapshot_set_id)
        .unwrap()
        .manifest
        .members
        .iter()
        .find(|member| member.dataset_ref == "dataset:bars_1d@v1")
        .unwrap()
        .snapshot_id;
    assert_eq!(
        test.gateway
            .store
            .invalidate_snapshot(
                snapshot_id,
                "conformance invalidation",
                "test",
                "trace-factor-invalidation",
            )
            .unwrap(),
        2
    );
    assert!(
        !test
            .gateway
            .store
            .get_factor_version(factor_version_id)
            .unwrap()
            .healthy
    );
    let transition = |state, key: &str| TransitionFactorVersion {
        factor_version_id,
        state,
        reason: "lifecycle conformance".to_owned(),
        actor: "test".to_owned(),
        trace_id: "trace-factor-lifecycle".to_owned(),
        idempotency_key: key.to_owned(),
    };
    assert_eq!(
        test.gateway
            .store
            .transition_factor_version(&transition(
                FactorVersionState::Deprecated,
                "factor-deprecate",
            ))
            .unwrap()
            .state,
        FactorVersionState::Deprecated
    );
    assert_eq!(
        test.gateway
            .store
            .transition_factor_version(&transition(FactorVersionState::Archived, "factor-archive",))
            .unwrap()
            .state,
        FactorVersionState::Archived
    );
    assert!(matches!(
        test.gateway.store.transition_factor_version(&transition(
            FactorVersionState::Active,
            "factor-reactivate",
        )),
        Err(ExperimentError::InvalidFactorVersionTransition { .. })
    ));
    let finished = test
        .gateway
        .call(
            "research.finish",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "state": "completed",
                "reason": "offline conformance loop complete",
                "idempotency_key": "conformance-finish"
            })
            .to_string(),
        )
        .unwrap();
    assert_eq!(finished["state"], "completed");
}

#[test]
#[allow(clippy::too_many_lines)]
fn promotion_requires_current_policy_owned_pareto_frontier() {
    let mut test = setup(6);
    test.gateway = test
        .gateway
        .clone()
        .with_conformance_executor(test.workspace.path());

    let simple = test
        .gateway
        .call(
            "candidate.compile",
            &test.token,
            &compile_request(test.run_id, "pareto_simple", "pareto-simple-compile").to_string(),
        )
        .unwrap();
    let mut dominated_request =
        compile_request(test.run_id, "pareto_dominated", "pareto-dominated-compile");
    dominated_request["factor_spec"]["expression"]["root"] = Value::from("abs_rank");
    dominated_request["factor_spec"]["expression"]["nodes"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "id": "abs_rank",
            "op": "abs@1",
            "inputs": ["rank"],
            "args": {}
        }));
    let dominated = test
        .gateway
        .call(
            "candidate.compile",
            &test.token,
            &dominated_request.to_string(),
        )
        .unwrap();
    assert_ne!(
        simple["family_fingerprint"],
        dominated["family_fingerprint"]
    );

    let evaluate = |candidate: &Value, prefix: &str| {
        let screened = test
            .gateway
            .call(
                "experiment.screen",
                &test.token,
                &serde_json::json!({
                    "api_version": "1.0",
                    "run_id": test.run_id,
                    "candidate_id": candidate["candidate_id"],
                    "screen_plan_ref": "screen:default@v1",
                    "idempotency_key": format!("{prefix}-screen")
                })
                .to_string(),
            )
            .unwrap();
        test.gateway
            .call(
                "experiment.evaluate",
                &test.token,
                &serde_json::json!({
                    "api_version": "1.0",
                    "run_id": test.run_id,
                    "candidate_id": candidate["candidate_id"],
                    "level": "selection",
                    "evidence_refs": [screened["evidence_id"]],
                    "reason": "exploration gate passed",
                    "idempotency_key": format!("{prefix}-selection")
                })
                .to_string(),
            )
            .unwrap()
    };
    let simple_selection = evaluate(&simple, "pareto-simple");
    let dominated_selection = evaluate(&dominated, "pareto-dominated");

    let context = test
        .gateway
        .call(
            "research.get_context",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id
            })
            .to_string(),
        )
        .unwrap();
    assert_eq!(context["pareto_policy"]["version"], "promotion-pareto@1");
    assert_eq!(
        context["pareto_frontier"],
        serde_json::json!([simple["candidate_id"].clone()])
    );

    let simple_id = ObjectId::from_str(simple["candidate_id"].as_str().unwrap()).unwrap();
    let (authorized_frontier, _, state_hash) = test.gateway.promotion_pareto(test.run_id).unwrap();
    let stale_authorization = PromotionAuthorization {
        run_id: test.run_id,
        candidate_id: simple_id,
        policy_version: "promotion-pareto@1".to_owned(),
        state_hash,
        frontier: authorized_frontier,
    };
    test.gateway
        .store
        .create_candidate(&CreateCandidate {
            run_id: test.run_id,
            factor_spec_hash: ContentHash::digest(b"concurrent-factor"),
            family_fingerprint: ContentHash::digest(b"concurrent-family"),
            plan_hash: ContentHash::digest(b"concurrent-plan"),
            actor: "concurrent-test".to_owned(),
            trace_id: "trace-concurrent-promotion".to_owned(),
            idempotency_key: "concurrent-promotion-candidate".to_owned(),
        })
        .unwrap();
    let stale = test.gateway.store.append_promotion_decision(
        &Decision {
            id: None,
            run_id: test.run_id,
            candidate_id: simple_id,
            action: DecisionAction::RequestPromotion,
            evidence_refs: vec![
                ObjectId::from_str(simple_selection["evidence_id"].as_str().unwrap()).unwrap(),
            ],
            reasoning_summary: "stale frontier must not commit".to_owned(),
            next_hypothesis_delta: None,
            confidence: Confidence::High,
            actor: "agent".to_owned(),
            trace_id: "trace-stale-promotion".to_owned(),
            idempotency_key: "stale-promotion".to_owned(),
            created_at: None,
        },
        &stale_authorization,
    );
    assert!(matches!(stale, Err(ExperimentError::PromotionStateChanged)));
    let context = test
        .gateway
        .call(
            "research.get_context",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id
            })
            .to_string(),
        )
        .unwrap();
    assert_eq!(
        context["pareto_frontier"],
        serde_json::json!([simple["candidate_id"].clone()])
    );

    let promotion = |candidate: &Value, evidence: &Value, key: &str| {
        serde_json::json!({
            "api_version": "1.0",
            "run_id": test.run_id,
            "candidate_id": candidate["candidate_id"],
            "action": "request_promotion",
            "evidence_refs": [evidence["evidence_id"]],
            "reasoning_summary": "selection gates passed",
            "next_hypothesis_delta": null,
            "confidence": "high",
            "agent_round": 5,
            "context_digest": context["context_digest"],
            "no_improvement_rounds": 0,
            "idempotency_key": key
        })
    };
    let rejected = test.gateway.call(
        "candidate.decide",
        &test.token,
        &promotion(
            &dominated,
            &dominated_selection,
            "pareto-dominated-promotion",
        )
        .to_string(),
    );
    let rejected = rejected.unwrap_err();
    assert!(matches!(
        &rejected,
        GatewayError::CandidateNotOnParetoFrontier(_)
    ));
    assert_eq!(rejected.envelope().code, ErrorCode::StateConflict);

    let promoted = test
        .gateway
        .call(
            "candidate.decide",
            &test.token,
            &promotion(&simple, &simple_selection, "pareto-simple-promotion").to_string(),
        )
        .unwrap();
    assert_eq!(promoted["action"], "request_promotion");
    let report = test
        .gateway
        .call(
            "report.generate",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id
            })
            .to_string(),
        )
        .unwrap();
    assert_eq!(report["pareto_frontier"], context["pareto_frontier"]);
    assert_eq!(report["pareto_candidates"], context["pareto_candidates"]);
    assert_eq!(report["pareto_policy"], context["pareto_policy"]);
}

#[test]
#[allow(clippy::too_many_lines)]
fn hft_candidate_requires_batch_replay_and_simulation_before_promotion() {
    let mut test = setup(10);
    test.gateway = test
        .gateway
        .clone()
        .with_conformance_executor(test.workspace.path());
    let compiled = test
        .gateway
        .call(
            "candidate.compile",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "hypothesis": {
                    "mechanism": "L1 midpoint state predicts the next event return",
                    "expected_sign": "nonlinear",
                    "horizon": "1s",
                    "regime": ["continuous"],
                    "falsification": "replay correlation or execution gates fail",
                    "mechanism_tags": ["hft", "l1"]
                },
                "factor_spec": hft_factor_spec(),
                "idempotency_key": "hft-compile"
            })
            .to_string(),
        )
        .unwrap();
    let screened = test
        .gateway
        .call(
            "experiment.screen",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "candidate_id": compiled["candidate_id"],
                "screen_plan_ref": "screen:default@v1",
                "idempotency_key": "hft-batch-proxy"
            })
            .to_string(),
        )
        .unwrap();
    assert_eq!(screened["state"], "succeeded");

    let replay_request = serde_json::json!({
        "api_version": "1.0",
        "run_id": test.run_id,
        "candidate_id": compiled["candidate_id"],
        "batch_evidence_id": screened["evidence_id"],
        "replay_plan_ref": "replay:l1_conformance@v1",
        "idempotency_key": "hft-full-replay"
    });
    let replayed = test
        .gateway
        .call("hft.replay", &test.token, &replay_request.to_string())
        .unwrap();
    assert_eq!(replayed["emission_count"], 10);
    assert_eq!(replayed["valid_samples"], 9);
    let replayed_again = test
        .gateway
        .call("hft.replay", &test.token, &replay_request.to_string())
        .unwrap();
    assert_eq!(replayed_again["evidence_id"], replayed["evidence_id"]);

    let selected = test
        .gateway
        .call(
            "experiment.evaluate",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "candidate_id": compiled["candidate_id"],
                "level": "selection",
                "evidence_refs": [screened["evidence_id"]],
                "reason": "batch proxy passed",
                "idempotency_key": "hft-selection"
            })
            .to_string(),
        )
        .unwrap();
    let context = test
        .gateway
        .call(
            "research.get_context",
            &test.token,
            &serde_json::json!({"api_version": "1.0", "run_id": test.run_id}).to_string(),
        )
        .unwrap();
    let premature = test.gateway.call(
        "candidate.decide",
        &test.token,
        &serde_json::json!({
            "api_version": "1.0",
            "run_id": test.run_id,
            "candidate_id": compiled["candidate_id"],
            "action": "request_promotion",
            "evidence_refs": [selected["evidence_id"], replayed["evidence_id"]],
            "reasoning_summary": "simulation has not run",
            "next_hypothesis_delta": null,
            "confidence": "medium",
            "agent_round": 4,
            "context_digest": context["context_digest"],
            "no_improvement_rounds": 0,
            "idempotency_key": "hft-premature-promotion"
        })
        .to_string(),
    );
    assert!(matches!(
        premature,
        Err(GatewayError::PromotionEvidenceRequired)
    ));

    let simulated = test
        .gateway
        .call(
            "hft.simulate",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "candidate_id": compiled["candidate_id"],
                "replay_evidence_id": replayed["evidence_id"],
                "simulation_plan_ref": "simulation:l1_conformance@v1",
                "idempotency_key": "hft-simulation"
            })
            .to_string(),
        )
        .unwrap();
    assert_eq!(simulated["order_count"], 3);
    assert_eq!(simulated["fill_count"], 3);
    assert_eq!(simulated["metrics"]["fill_ratio"], 1.0);

    let promoted = test
        .gateway
        .call(
            "candidate.decide",
            &test.token,
            &serde_json::json!({
                "api_version": "1.0",
                "run_id": test.run_id,
                "candidate_id": compiled["candidate_id"],
                "action": "request_promotion",
                "evidence_refs": [
                    selected["evidence_id"],
                    replayed["evidence_id"],
                    simulated["evidence_id"]
                ],
                "reasoning_summary": "selection, replay, and execution Evidence passed",
                "next_hypothesis_delta": null,
                "confidence": "high",
                "agent_round": 6,
                "context_digest": context["context_digest"],
                "no_improvement_rounds": 0,
                "idempotency_key": "hft-promotion"
            })
            .to_string(),
        )
        .unwrap();
    assert_eq!(promoted["action"], "request_promotion");

    let raw_event_injection = test.gateway.call(
        "hft.replay",
        &test.token,
        &serde_json::json!({
            "api_version": "1.0",
            "run_id": test.run_id,
            "candidate_id": compiled["candidate_id"],
            "batch_evidence_id": screened["evidence_id"],
            "replay_plan_ref": "replay:l1_conformance@v1",
            "events": [],
            "idempotency_key": "hft-injection"
        })
        .to_string(),
    );
    assert!(matches!(raw_event_injection, Err(GatewayError::Json(_))));
}
