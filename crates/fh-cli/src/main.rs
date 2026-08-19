use std::{error::Error, fs, path::PathBuf, process::ExitCode, str::FromStr};

use clap::{Args, Parser, Subcommand};
use fh_data::{
    ScanRequest, builtin_descriptors, descriptor_for_ref, load_manifest,
    materialize_golden_fixtures, scan_snapshot, validate_manifest,
};

#[derive(Debug, Parser)]
#[command(name = "fh", version, about = "Factor Harness control-plane CLI")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Inspect, materialize, and validate data contracts.
    Data {
        #[command(subcommand)]
        command: DataCommand,
    },
    /// Compile and inspect agent-safe `FactorSpec` plans.
    Factor {
        #[command(subcommand)]
        command: FactorCommand,
    },
    /// Validate and execute forward-looking label contracts.
    Label {
        #[command(subcommand)]
        command: LabelCommand,
    },
    /// Manage governed research runs, experiments, evidence, and decisions.
    Experiment {
        #[command(subcommand)]
        command: ExperimentCommand,
    },
}

#[derive(Debug, Args)]
struct StoreArgs {
    #[arg(long)]
    database: PathBuf,
    #[arg(long)]
    workspace: PathBuf,
}

#[derive(Debug, Subcommand)]
enum LabelCommand {
    /// Validate and content-hash a `LabelSpec` JSON document.
    Validate { spec: PathBuf },
    /// Compute labels from a `LabelSpec` and JSON observation array.
    Compute {
        spec: PathBuf,
        observations: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum ExperimentCommand {
    /// Verify and register one sealed dataset snapshot request.
    SnapshotRegister {
        #[command(flatten)]
        store: StoreArgs,
        request: PathBuf,
    },
    /// Read one registered dataset snapshot.
    SnapshotShow {
        #[command(flatten)]
        store: StoreArgs,
        snapshot_id: String,
    },
    /// Register one immutable set of verified dataset snapshots.
    SnapshotSetRegister {
        #[command(flatten)]
        store: StoreArgs,
        request: PathBuf,
    },
    /// Read one registered Data Snapshot Set.
    SnapshotSetShow {
        #[command(flatten)]
        store: StoreArgs,
        snapshot_set_id: String,
    },
    /// Create an idempotent research run from request JSON.
    RunCreate {
        #[command(flatten)]
        store: StoreArgs,
        request: PathBuf,
    },
    /// Register an immutable compiled candidate from request JSON.
    CandidateCreate {
        #[command(flatten)]
        store: StoreArgs,
        request: PathBuf,
    },
    /// Authorize and reserve an asynchronous experiment.
    Screen {
        #[command(flatten)]
        store: StoreArgs,
        grant: PathBuf,
        request: PathBuf,
    },
    /// Start an idempotent experiment attempt.
    Begin {
        #[command(flatten)]
        store: StoreArgs,
        request: PathBuf,
    },
    /// Atomically commit artifact and evidence request JSON.
    Commit {
        #[command(flatten)]
        store: StoreArgs,
        request: PathBuf,
    },
    /// Read current experiment state.
    Status {
        #[command(flatten)]
        store: StoreArgs,
        experiment_id: String,
    },
    /// Cooperatively cancel an experiment from request JSON.
    Cancel {
        #[command(flatten)]
        store: StoreArgs,
        request: PathBuf,
    },
    /// Append an evidence-backed decision from request JSON.
    Decide {
        #[command(flatten)]
        store: StoreArgs,
        request: PathBuf,
    },
    /// Read one immutable Factor Version and its promotion lineage.
    FactorVersionShow {
        #[command(flatten)]
        store: StoreArgs,
        factor_version_id: String,
    },
    /// Deprecate or archive a Factor Version from transition request JSON.
    FactorVersionTransition {
        #[command(flatten)]
        store: StoreArgs,
        request: PathBuf,
    },
    /// Print experiment, evidence, and budget facts.
    Report {
        #[command(flatten)]
        store: StoreArgs,
        experiment_id: String,
    },
}

#[derive(Debug, Subcommand)]
enum FactorCommand {
    /// Compile `FactorSpec` JSON to a typed, self-hashed execution plan.
    Compile { spec: PathBuf },
    /// List the immutable built-in operator registry.
    Operators,
}

#[derive(Debug, Subcommand)]
enum DataCommand {
    /// List built-in dataset schemas.
    SchemaList,
    /// Describe one exact dataset resource reference.
    Describe { dataset_ref: String },
    /// Convert checked-in golden CSV files to Parquet and sealed snapshots.
    MaterializeGolden {
        #[arg(long)]
        source: PathBuf,
        #[arg(long)]
        workspace: PathBuf,
    },
    /// Validate a sealed manifest and all referenced local partitions.
    Validate {
        manifest: PathBuf,
        #[arg(long)]
        root: PathBuf,
    },
    /// Scan a sealed local snapshot with projection and PIT availability filtering.
    Scan {
        manifest: PathBuf,
        #[arg(long)]
        root: PathBuf,
        #[arg(long, value_delimiter = ',')]
        columns: Vec<String>,
        #[arg(long)]
        event_time_start: Option<String>,
        #[arg(long)]
        event_time_end: Option<String>,
        #[arg(long)]
        decision_time: Option<String>,
    },
}

fn main() -> ExitCode {
    match run(Cli::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let envelope = cli_error_envelope(error.as_ref());
            eprintln!(
                "{}",
                serde_json::to_string(&envelope).unwrap_or_else(|_| {
                    "{\"code\":\"INTERNAL_INVARIANT_VIOLATION\",\"category\":\"internal\",\"message\":\"failed to serialize CLI error\",\"retryable\":false}".to_owned()
                })
            );
            ExitCode::FAILURE
        }
    }
}

fn cli_error_envelope(error: &(dyn Error + 'static)) -> fh_types::ErrorEnvelope {
    if let Some(error) = error.downcast_ref::<fh_experiment::ExperimentError>() {
        return error.envelope();
    }
    let (code, category, retryable, impact, next_step) = if error.is::<std::io::Error>() {
        (
            fh_types::ErrorCode::StorageFailed,
            fh_types::ErrorCategory::Storage,
            true,
            "the requested file or artifact operation did not complete",
            "verify the path and storage availability, then retry",
        )
    } else if error.is::<serde_json::Error>() || error.is::<fh_compiler::CompileError>() {
        (
            fh_types::ErrorCode::ValidationFailed,
            fh_types::ErrorCategory::Validation,
            false,
            "the CLI request was rejected before a new fact was committed",
            "correct the typed JSON or FactorSpec using the diagnostic",
        )
    } else {
        (
            fh_types::ErrorCode::InternalInvariantViolation,
            fh_types::ErrorCategory::Internal,
            false,
            "the CLI operation did not complete",
            "preserve the trace ID and inspect the safe diagnostic",
        )
    };
    fh_types::ErrorEnvelope::new(code, category, error.to_string(), retryable).with_details(
        serde_json::json!({
            "impact": impact,
            "next_step": next_step,
        }),
    )
}

#[allow(clippy::too_many_lines)]
fn run(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    match cli.command {
        Command::Data { command } => match command {
            DataCommand::SchemaList => {
                for descriptor in builtin_descriptors()? {
                    println!(
                        "{}\t{}\t{}",
                        descriptor.dataset, descriptor.schema_id, descriptor.fingerprint
                    );
                }
            }
            DataCommand::Describe { dataset_ref } => {
                let descriptor = descriptor_for_ref(&dataset_ref)?;
                let fields = descriptor
                    .schema
                    .fields()
                    .iter()
                    .map(|field| {
                        serde_json::json!({
                            "name": field.name(),
                            "data_type": format!("{:?}", field.data_type()),
                            "nullable": field.is_nullable(),
                            "metadata": field.metadata(),
                        })
                    })
                    .collect::<Vec<_>>();
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "dataset_ref": descriptor.dataset.resource_ref(),
                        "schema_id": descriptor.schema_id,
                        "schema_version": descriptor.schema_version,
                        "fingerprint": descriptor.fingerprint,
                        "ordering": descriptor.ordering,
                        "fields": fields,
                    }))?
                );
            }
            DataCommand::MaterializeGolden { source, workspace } => {
                let result = materialize_golden_fixtures(&source, &workspace)?;
                println!("{}", serde_json::to_string_pretty(&result)?);
            }
            DataCommand::Validate { manifest, root } => {
                let manifest = load_manifest(&manifest)?;
                let report = validate_manifest(
                    &manifest,
                    &root,
                    fh_types::TimestampNs::parse("2026-08-14T10:10:00Z")?,
                )?;
                println!("{}", serde_json::to_string_pretty(&report)?);
                if report.blocks_strict_seal() {
                    return Err("snapshot failed strict validation".into());
                }
            }
            DataCommand::Scan {
                manifest,
                root,
                columns,
                event_time_start,
                event_time_end,
                decision_time,
            } => {
                let manifest = load_manifest(&manifest)?;
                let request = ScanRequest {
                    projection: columns,
                    event_time_start: parse_optional_timestamp(event_time_start)?,
                    event_time_end: parse_optional_timestamp(event_time_end)?,
                    decision_time: parse_optional_timestamp(decision_time)?,
                    ..ScanRequest::default()
                };
                let output = scan_snapshot(&manifest, &root, &request)?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "dataset_ref": manifest.dataset_ref,
                        "snapshot_id": manifest.snapshot_id,
                        "partitions_scanned": output.partitions_scanned,
                        "partitions_pruned": output.partitions_pruned,
                        "rows_read": output.rows_read,
                        "rows_returned": output.rows_returned,
                        "record_batches": output.batches.len(),
                        "columns": output.batches.first().map(|batch| {
                            batch.schema().fields().iter().map(|field| field.name().clone()).collect::<Vec<_>>()
                        }).unwrap_or_default(),
                    }))?
                );
            }
        },
        Command::Factor { command } => match command {
            FactorCommand::Compile { spec } => {
                let source = fs::read_to_string(spec)?;
                let plan = fh_compiler::FactorCompiler::builtins()?.compile_json(&source)?;
                println!("{}", serde_json::to_string_pretty(&plan)?);
            }
            FactorCommand::Operators => {
                let registry = fh_operators::OperatorRegistry::builtins()?;
                println!("registry_hash\t{}", registry.fingerprint());
                for descriptor in registry.iter() {
                    println!(
                        "{}\t{:?}\t{:?}\t{:?}",
                        descriptor.id,
                        descriptor.type_rule,
                        descriptor.batch_support,
                        descriptor.stream_support
                    );
                }
            }
        },
        Command::Label { command } => run_label(command)?,
        Command::Experiment { command } => run_experiment(command)?,
    }
    Ok(())
}

fn run_label(command: LabelCommand) -> Result<(), Box<dyn std::error::Error>> {
    match command {
        LabelCommand::Validate { spec } => {
            let spec = fh_labels::LabelSpec::parse_json(&fs::read_to_string(spec)?)?;
            let content_hash = spec.content_hash()?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "spec": spec,
                    "content_hash": content_hash,
                }))?
            );
        }
        LabelCommand::Compute { spec, observations } => {
            let spec = fh_labels::LabelSpec::parse_json(&fs::read_to_string(spec)?)?;
            let observations: Vec<fh_labels::PriceObservation> =
                serde_json::from_str(&fs::read_to_string(observations)?)?;
            let labels = fh_labels::LabelEngine.compute(&spec, &observations)?;
            println!("{}", serde_json::to_string_pretty(&labels)?);
        }
    }
    Ok(())
}

#[allow(clippy::too_many_lines)]
fn run_experiment(command: ExperimentCommand) -> Result<(), Box<dyn std::error::Error>> {
    match command {
        ExperimentCommand::SnapshotRegister { store, request } => {
            let store = open_store(&store)?;
            let request: fh_experiment::RegisterDataSnapshot = read_json(&request)?;
            print_json(&store.register_data_snapshot(&request)?)?;
        }
        ExperimentCommand::SnapshotShow { store, snapshot_id } => {
            let store = open_store(&store)?;
            print_json(&store.get_data_snapshot(fh_types::ObjectId::from_str(&snapshot_id)?)?)?;
        }
        ExperimentCommand::SnapshotSetRegister { store, request } => {
            let store = open_store(&store)?;
            let request: fh_experiment::RegisterDataSnapshotSet = read_json(&request)?;
            print_json(&store.register_data_snapshot_set(&request)?)?;
        }
        ExperimentCommand::SnapshotSetShow {
            store,
            snapshot_set_id,
        } => {
            let store = open_store(&store)?;
            print_json(
                &store.get_data_snapshot_set(fh_types::ObjectId::from_str(&snapshot_set_id)?)?,
            )?;
        }
        ExperimentCommand::RunCreate { store, request } => {
            let store = open_store(&store)?;
            let request: fh_experiment::CreateRun = read_json(&request)?;
            print_json(&store.create_run(&request)?)?;
        }
        ExperimentCommand::CandidateCreate { store, request } => {
            let store = open_store(&store)?;
            let request: fh_experiment::CreateCandidate = read_json(&request)?;
            print_json(&store.create_candidate(&request)?)?;
        }
        ExperimentCommand::Screen {
            store,
            grant,
            request,
        } => {
            let store = open_store(&store)?;
            let grant: fh_experiment::AccessGrant = read_json(&grant)?;
            let request: fh_experiment::CreateExperiment = read_json(&request)?;
            print_json(&store.create_experiment(&grant, &request)?)?;
        }
        ExperimentCommand::Begin { store, request } => {
            let store = open_store(&store)?;
            let request: fh_experiment::BeginAttempt = read_json(&request)?;
            print_json(&store.begin_attempt(&request)?)?;
        }
        ExperimentCommand::Commit { store, request } => {
            let store = open_store(&store)?;
            let request: fh_experiment::CommitResult = read_json(&request)?;
            print_json(&store.commit_result(&request)?)?;
        }
        ExperimentCommand::Status {
            store,
            experiment_id,
        } => {
            let store = open_store(&store)?;
            let id = fh_types::ObjectId::from_str(&experiment_id)?;
            print_json(&store.get_experiment(id)?)?;
        }
        ExperimentCommand::Cancel { store, request } => {
            let store = open_store(&store)?;
            let request: fh_experiment::CancelExperiment = read_json(&request)?;
            print_json(&store.cancel_experiment(&request)?)?;
        }
        ExperimentCommand::Decide { store, request } => {
            let store = open_store(&store)?;
            let request: fh_experiment::Decision = read_json(&request)?;
            print_json(&store.append_decision(&request)?)?;
        }
        ExperimentCommand::FactorVersionShow {
            store,
            factor_version_id,
        } => {
            let store = open_store(&store)?;
            print_json(
                &store.get_factor_version(fh_types::ObjectId::from_str(&factor_version_id)?)?,
            )?;
        }
        ExperimentCommand::FactorVersionTransition { store, request } => {
            let store = open_store(&store)?;
            let request: fh_experiment::TransitionFactorVersion = read_json(&request)?;
            print_json(&store.transition_factor_version(&request)?)?;
        }
        ExperimentCommand::Report {
            store,
            experiment_id,
        } => {
            let store = open_store(&store)?;
            let experiment = store.get_experiment(fh_types::ObjectId::from_str(&experiment_id)?)?;
            let evidence = experiment
                .evidence_id
                .map(|id| store.get_evidence(id))
                .transpose()?;
            let budget = store.budget_state(experiment.descriptor.run_id)?;
            print_json(&serde_json::json!({
                "experiment": experiment,
                "evidence": evidence,
                "budget": budget,
            }))?;
        }
    }
    Ok(())
}

fn open_store(
    args: &StoreArgs,
) -> Result<fh_experiment::SqliteExperimentStore, fh_experiment::ExperimentError> {
    fh_experiment::SqliteExperimentStore::open(&args.database, &args.workspace)
}

fn read_json<T: serde::de::DeserializeOwned>(
    path: &PathBuf,
) -> Result<T, Box<dyn std::error::Error>> {
    Ok(serde_json::from_str(&fs::read_to_string(path)?)?)
}

fn print_json(value: &impl serde::Serialize) -> Result<(), serde_json::Error> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}

fn parse_optional_timestamp(
    value: Option<String>,
) -> Result<Option<fh_types::TimestampNs>, fh_types::TimestampError> {
    value
        .map(|value| fh_types::TimestampNs::parse(&value))
        .transpose()
}
