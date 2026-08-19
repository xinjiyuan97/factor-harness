use std::collections::BTreeMap;

use fh_ir::{FactorSpec, Parameter};
use fh_types::{ContentHash, TimestampNs};
use serde_json::Value;

use super::*;

fn hash(value: &str) -> ContentHash {
    ContentHash::digest(value.as_bytes())
}

fn parametrized_spec() -> FactorSpec {
    let mut specs: Vec<Value> =
        serde_json::from_str(include_str!("../../../fixtures/factors/golden_specs.json")).unwrap();
    let mut spec = specs.remove(0);
    spec["parameters"] = serde_json::json!({"window":{"type":"int","value":2}});
    spec["expression"]["nodes"][1]["args"]["periods"] = Value::String("$window".to_owned());
    FactorSpec::parse_json(&serde_json::to_string(&spec).unwrap()).unwrap()
}

fn search_plan(strategy: SearchStrategy) -> SearchPlan {
    SearchPlan {
        schema_version: "1.0".to_owned(),
        strategy,
        domains: BTreeMap::from([(
            "window".to_owned(),
            ParameterDomain::Int {
                values: vec![1, 2, 3, 5],
            },
        )]),
        max_trials: 4,
    }
}

#[test]
fn parameter_variants_share_family_and_every_trial_enters_ledger() {
    let base = parametrized_spec();
    let optimizer = ParameterOptimizer;
    let batch = optimizer
        .propose(&base, &search_plan(SearchStrategy::Grid))
        .unwrap();
    assert_eq!(batch.trials.len(), 4);
    assert!(
        batch
            .trials
            .iter()
            .all(|trial| trial.family_fingerprint == batch.family_fingerprint)
    );
    assert_eq!(
        batch
            .trials
            .iter()
            .map(|trial| trial.factor_spec_hash)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        4
    );

    let mut changed = base.clone();
    changed
        .parameters
        .insert("window".to_owned(), Parameter::Int(99));
    assert_eq!(
        factor_family_fingerprint(&serde_json::to_value(&base).unwrap()).unwrap(),
        factor_family_fingerprint(&serde_json::to_value(&changed).unwrap()).unwrap()
    );

    let mut ledger = AttemptLedger::new(batch.family_fingerprint, 0.05).unwrap();
    for trial in &batch.trials {
        ledger.register(trial, true).unwrap();
    }
    ledger.start(batch.trials[0].trial_id).unwrap();
    ledger
        .succeed(batch.trials[0].trial_id, 0.12, Some(0.01))
        .unwrap();
    ledger.prune(batch.trials[1].trial_id).unwrap();
    let summary = ledger.multiple_testing_summary();
    assert_eq!(summary.registered_attempts, 4);
    assert_eq!(summary.selection_attempts, 4);
    assert!((summary.adjusted_alpha - 0.0125).abs() < 1.0e-12);
    assert!((summary.adjusted_p_values[&batch.trials[0].trial_id] - 0.04).abs() < 1.0e-12);
}

#[test]
fn successive_halving_is_seeded_ranked_and_resource_bounded() {
    let plan = search_plan(SearchStrategy::SuccessiveHalving {
        seed: 7,
        reduction_factor: 2,
        min_resource: 10,
        max_resource: 40,
    });
    let optimizer = ParameterOptimizer;
    let first = optimizer.propose(&parametrized_spec(), &plan).unwrap();
    let repeated = optimizer.propose(&parametrized_spec(), &plan).unwrap();
    assert_eq!(first, repeated);
    let completed = first
        .trials
        .iter()
        .enumerate()
        .map(|(index, trial)| CompletedTrial {
            trial: trial.clone(),
            objective: f64::from(u32::try_from(index).unwrap()),
        })
        .collect::<Vec<_>>();
    let second = optimizer.advance(&plan, &completed).unwrap();
    assert_eq!(second.len(), 2);
    assert!(
        second
            .iter()
            .all(|trial| trial.rung == 1 && trial.resource == 20)
    );
    let second_completed = second
        .into_iter()
        .map(|trial| CompletedTrial {
            trial,
            objective: 1.0,
        })
        .collect::<Vec<_>>();
    let third = optimizer.advance(&plan, &second_completed).unwrap();
    assert_eq!(third.len(), 1);
    assert_eq!(third[0].resource, 40);
}

#[test]
fn compiler_backed_grammar_keeps_rejections_observable() {
    let plan = MutationPlan {
        schema_version: "1.0".to_owned(),
        replacements: BTreeMap::from([(
            "return@1".to_owned(),
            vec!["log_return@1".to_owned(), "rolling_mean@1".to_owned()],
        )]),
        max_variants: 2,
    };
    let batch = TypedGrammarMutator::builtins()
        .unwrap()
        .mutate(&parametrized_spec(), &plan)
        .unwrap();
    assert_eq!(batch.accepted.len(), 1);
    assert_eq!(batch.accepted[0].to_operator, "log_return@1");
    assert_eq!(batch.rejected.len(), 1);
    assert_eq!(batch.rejected[0].to_operator, "rolling_mean@1");
}

#[test]
fn correlation_clustering_and_residualization_are_deterministic() {
    let first = hash("first");
    let duplicate = hash("duplicate");
    let independent = hash("independent");
    let series = vec![
        FactorSeries {
            factor_id: independent,
            values: vec![Some(1.0), Some(-1.0), Some(1.0), Some(-1.0)],
        },
        FactorSeries {
            factor_id: first,
            values: vec![Some(1.0), Some(2.0), Some(3.0), Some(4.0)],
        },
        FactorSeries {
            factor_id: duplicate,
            values: vec![Some(2.0), Some(4.0), Some(6.0), Some(8.0)],
        },
    ];
    let analyzer = NoveltyAnalyzer;
    let report = analyzer.analyze(&series, 0.95).unwrap();
    assert_eq!(report.edges.len(), 1);
    assert_eq!(report.clusters.len(), 2);
    assert!(
        report
            .scores
            .iter()
            .find(|score| score.factor_id == first)
            .unwrap()
            .novelty
            .abs()
            < 1.0e-12
    );
    let residual = analyzer
        .residualize(&series, duplicate, &[first], 1.0e-9)
        .unwrap();
    assert!(
        residual
            .values
            .iter()
            .flatten()
            .all(|value| value.abs() < 1.0e-8)
    );
}

fn row(time: i64, first: ContentHash, second: ContentHash, label: f64) -> FeatureRow {
    FeatureRow {
        observation_time: TimestampNs::from_unix_nanos(time),
        features: BTreeMap::from([
            (second, Some(f64::from(i32::try_from(time * 2).unwrap()))),
            (first, Some(f64::from(i32::try_from(time).unwrap()))),
        ]),
        label: Some(label),
    }
}

#[test]
fn model_fitting_is_order_invariant_and_walk_forward_is_train_only() {
    let first = hash("feature-a");
    let second = hash("feature-b");
    let all_rows = vec![
        row(1, first, second, 3.0),
        row(2, first, second, 6.0),
        row(3, first, second, 9.0),
        row(4, first, second, -999.0),
    ];
    let request = ModelFitRequest {
        schema_version: "1.0".to_owned(),
        method: CombinationMethod::Ridge { lambda: 0.1 },
        preprocessing: PreprocessPlan {
            zscore: true,
            clip_stddevs: None,
            missing: MissingPolicy::Mean,
        },
        dataset: ModelDataset {
            source_artifact_hash: hash("source"),
            split_plan_hash: hash("split"),
            view: TrainingView::Selection,
            rows: all_rows.clone(),
        },
    };
    let fold = WalkForwardFold {
        fold_id: "fold_1".to_owned(),
        train_start: TimestampNs::from_unix_nanos(1),
        train_end: TimestampNs::from_unix_nanos(4),
        validation_start: TimestampNs::from_unix_nanos(4),
        validation_end: TimestampNs::from_unix_nanos(5),
    };
    let fitter = ModelFitter;
    let result = fitter.fit_walk_forward(&request, &[fold]).unwrap();
    let mut train_only = request.clone();
    train_only.dataset.rows.truncate(3);
    let direct = fitter.fit(&train_only).unwrap();
    assert_eq!(result.models["fold_1"], direct);
    assert_eq!(result.predictions["fold_1"].len(), 1);
    assert_eq!(
        direct.components,
        vec![first.min(second), first.max(second)]
    );
    direct.verify_hash().unwrap();
}
