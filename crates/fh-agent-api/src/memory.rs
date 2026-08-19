use std::{
    path::PathBuf,
    str::FromStr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use fh_compiler::ExecutionPlan;
use fh_types::{ContentHash, ObjectId, TimestampNs};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use thiserror::Error;

const SCHEMA: &str = r"
CREATE TABLE IF NOT EXISTS research_memory (
    id TEXT PRIMARY KEY,
    event_key TEXT NOT NULL UNIQUE,
    run_id TEXT NOT NULL,
    candidate_id TEXT,
    family_fingerprint TEXT,
    mechanism_tags_json TEXT NOT NULL,
    status TEXT NOT NULL,
    summary TEXT NOT NULL,
    failure_class TEXT,
    evidence_refs_json TEXT NOT NULL,
    created_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_memory_family
ON research_memory(family_fingerprint, created_at_ns);
CREATE TABLE IF NOT EXISTS agent_checkpoints (
    run_id TEXT PRIMARY KEY,
    round INTEGER NOT NULL,
    context_digest TEXT NOT NULL,
    last_decision_id TEXT,
    no_improvement_rounds INTEGER NOT NULL,
    state TEXT NOT NULL,
    updated_at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS candidate_plans (
    candidate_id TEXT PRIMARY KEY,
    plan_json TEXT NOT NULL,
    plan_hash TEXT NOT NULL,
    created_at_ns INTEGER NOT NULL
);
";

/// Stable failure categories used to retrieve lessons across runs.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureClass {
    CompileRejected,
    LeakageRejected,
    DuplicateFamily,
    EvidenceGateFailed,
    ExecutionFailed,
    BudgetExhausted,
    ModelUnavailable,
}

impl FailureClass {
    const fn as_str(self) -> &'static str {
        match self {
            Self::CompileRejected => "compile_rejected",
            Self::LeakageRejected => "leakage_rejected",
            Self::DuplicateFamily => "duplicate_family",
            Self::EvidenceGateFailed => "evidence_gate_failed",
            Self::ExecutionFailed => "execution_failed",
            Self::BudgetExhausted => "budget_exhausted",
            Self::ModelUnavailable => "model_unavailable",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "compile_rejected" => Self::CompileRejected,
            "leakage_rejected" => Self::LeakageRejected,
            "duplicate_family" => Self::DuplicateFamily,
            "evidence_gate_failed" => Self::EvidenceGateFailed,
            "execution_failed" => Self::ExecutionFailed,
            "budget_exhausted" => Self::BudgetExhausted,
            "model_unavailable" => Self::ModelUnavailable,
            _ => return None,
        })
    }
}

/// One structured research-memory fact.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MemoryEntry {
    pub id: ObjectId,
    pub run_id: ObjectId,
    pub candidate_id: Option<ObjectId>,
    pub family_fingerprint: Option<ContentHash>,
    pub mechanism_tags: Vec<String>,
    pub status: String,
    pub summary: String,
    pub failure_class: Option<FailureClass>,
    pub evidence_refs: Vec<ObjectId>,
    pub created_at: TimestampNs,
}

/// Internal append request with a deterministic event key.
#[derive(Clone, Debug)]
pub struct AppendMemory {
    pub event_key: String,
    pub run_id: ObjectId,
    pub candidate_id: Option<ObjectId>,
    pub family_fingerprint: Option<ContentHash>,
    pub mechanism_tags: Vec<String>,
    pub status: String,
    pub summary: String,
    pub failure_class: Option<FailureClass>,
    pub evidence_refs: Vec<ObjectId>,
}

/// Durable Agent continuation point.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AgentCheckpoint {
    pub run_id: ObjectId,
    pub round: u32,
    pub context_digest: ContentHash,
    pub last_decision_id: Option<ObjectId>,
    pub no_improvement_rounds: u32,
    pub state: String,
    pub updated_at: TimestampNs,
}

/// SQLite-backed structured memory and Agent checkpoint store.
#[derive(Clone, Debug)]
pub struct ResearchMemory {
    path: PathBuf,
}

impl ResearchMemory {
    /// Opens or creates a durable memory database.
    ///
    /// # Errors
    ///
    /// Returns an error when `SQLite` initialization fails.
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, MemoryError> {
        let memory = Self { path: path.into() };
        memory.connection()?.execute_batch(SCHEMA)?;
        Ok(memory)
    }

    fn connection(&self) -> Result<Connection, MemoryError> {
        let connection = Connection::open(&self.path)?;
        connection.busy_timeout(Duration::from_secs(10))?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        Ok(connection)
    }

    /// Appends once per event key, returning the original entry on retry.
    ///
    /// # Errors
    ///
    /// Returns an error for database, JSON, clock, or identity failures.
    pub fn append(&self, request: &AppendMemory) -> Result<MemoryEntry, MemoryError> {
        let connection = self.connection()?;
        if let Some(id) = connection
            .query_row(
                "SELECT id FROM research_memory WHERE event_key = ?1",
                [&request.event_key],
                |row| row.get::<_, String>(0),
            )
            .optional()?
        {
            return read_entry(&connection, parse_object_id(id)?);
        }
        let id = ObjectId::new();
        let now = now()?;
        connection.execute(
            "INSERT INTO research_memory
             (id, event_key, run_id, candidate_id, family_fingerprint,
              mechanism_tags_json, status, summary, failure_class,
              evidence_refs_json, created_at_ns)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                id.to_string(),
                request.event_key,
                request.run_id.to_string(),
                request.candidate_id.map(|value| value.to_string()),
                request.family_fingerprint.map(|value| value.to_string()),
                serde_json::to_string(&request.mechanism_tags)?,
                request.status,
                request.summary,
                request.failure_class.map(FailureClass::as_str),
                serde_json::to_string(&request.evidence_refs)?,
                now.unix_nanos()
            ],
        )?;
        read_entry(&connection, id)
    }

    /// Finds exact-family lessons across all prior/current runs.
    ///
    /// # Errors
    ///
    /// Returns an error for database or persisted identity failures.
    pub fn search_family(
        &self,
        family_fingerprint: ContentHash,
        limit: u32,
    ) -> Result<Vec<MemoryEntry>, MemoryError> {
        let connection = self.connection()?;
        let mut statement = connection.prepare(
            "SELECT id FROM research_memory WHERE family_fingerprint = ?1
             ORDER BY created_at_ns DESC LIMIT ?2",
        )?;
        let ids = statement
            .query_map(
                params![family_fingerprint.to_string(), i64::from(limit)],
                |row| row.get::<_, String>(0),
            )?
            .collect::<Result<Vec<_>, _>>()?;
        ids.into_iter()
            .map(|id| read_entry(&connection, parse_object_id(id)?))
            .collect()
    }

    /// Returns recent entries for one run.
    ///
    /// # Errors
    ///
    /// Returns an error for database or persisted identity failures.
    pub fn recent(&self, run_id: ObjectId, limit: u32) -> Result<Vec<MemoryEntry>, MemoryError> {
        let connection = self.connection()?;
        let mut statement = connection.prepare(
            "SELECT id FROM research_memory WHERE run_id = ?1
             ORDER BY created_at_ns DESC LIMIT ?2",
        )?;
        let ids = statement
            .query_map(params![run_id.to_string(), i64::from(limit)], |row| {
                row.get::<_, String>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?;
        ids.into_iter()
            .map(|id| read_entry(&connection, parse_object_id(id)?))
            .collect()
    }

    /// Saves a monotonic round checkpoint; stale writers cannot rewind it.
    ///
    /// # Errors
    ///
    /// Returns an error for database, clock, or integer failures.
    pub fn save_checkpoint(
        &self,
        run_id: ObjectId,
        round: u32,
        context_digest: ContentHash,
        last_decision_id: Option<ObjectId>,
        no_improvement_rounds: u32,
        state: &str,
    ) -> Result<AgentCheckpoint, MemoryError> {
        let connection = self.connection()?;
        let now = now()?;
        connection.execute(
            "INSERT INTO agent_checkpoints
             (run_id, round, context_digest, last_decision_id,
              no_improvement_rounds, state, updated_at_ns)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(run_id) DO UPDATE SET
               round = excluded.round,
               context_digest = excluded.context_digest,
               last_decision_id = excluded.last_decision_id,
               no_improvement_rounds = excluded.no_improvement_rounds,
               state = excluded.state,
               updated_at_ns = excluded.updated_at_ns
             WHERE excluded.round >= agent_checkpoints.round",
            params![
                run_id.to_string(),
                i64::from(round),
                context_digest.to_string(),
                last_decision_id.map(|value| value.to_string()),
                i64::from(no_improvement_rounds),
                state,
                now.unix_nanos()
            ],
        )?;
        self.checkpoint(run_id)?
            .ok_or(MemoryError::CheckpointMissing)
    }

    /// Loads the latest committed checkpoint.
    ///
    /// # Errors
    ///
    /// Returns an error for database or persisted identity failures.
    pub fn checkpoint(&self, run_id: ObjectId) -> Result<Option<AgentCheckpoint>, MemoryError> {
        let connection = self.connection()?;
        let row = connection
            .query_row(
                "SELECT round, context_digest, last_decision_id,
                        no_improvement_rounds, state, updated_at_ns
                 FROM agent_checkpoints WHERE run_id = ?1",
                [run_id.to_string()],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, i64>(5)?,
                    ))
                },
            )
            .optional()?;
        row.map(|row| {
            Ok(AgentCheckpoint {
                run_id,
                round: u32::try_from(row.0).map_err(|_| MemoryError::IntegerOverflow)?,
                context_digest: parse_hash(row.1)?,
                last_decision_id: row.2.map(parse_object_id).transpose()?,
                no_improvement_rounds: u32::try_from(row.3)
                    .map_err(|_| MemoryError::IntegerOverflow)?,
                state: row.4,
                updated_at: TimestampNs::from_unix_nanos(row.5),
            })
        })
        .transpose()
    }

    /// Persists the immutable compiled plan needed by local schedulers after Agent restart.
    ///
    /// # Errors
    ///
    /// Returns an error for plan-hash conflicts, serialization, database, or clock failures.
    pub fn save_candidate_plan(
        &self,
        candidate_id: ObjectId,
        plan: &ExecutionPlan,
    ) -> Result<(), MemoryError> {
        let connection = self.connection()?;
        let existing = connection
            .query_row(
                "SELECT plan_hash FROM candidate_plans WHERE candidate_id = ?1",
                [candidate_id.to_string()],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        if let Some(existing) = existing {
            if existing != plan.plan_hash.to_string() {
                return Err(MemoryError::PlanConflict(candidate_id));
            }
            return Ok(());
        }
        connection.execute(
            "INSERT INTO candidate_plans
             (candidate_id, plan_json, plan_hash, created_at_ns) VALUES (?1, ?2, ?3, ?4)",
            params![
                candidate_id.to_string(),
                serde_json::to_string(plan)?,
                plan.plan_hash.to_string(),
                now()?.unix_nanos()
            ],
        )?;
        Ok(())
    }

    /// Loads and self-verifies one persisted compiled plan.
    ///
    /// # Errors
    ///
    /// Returns an error for missing/corrupt plans or database failures.
    pub fn candidate_plan(&self, candidate_id: ObjectId) -> Result<ExecutionPlan, MemoryError> {
        let source = self
            .connection()?
            .query_row(
                "SELECT plan_json FROM candidate_plans WHERE candidate_id = ?1",
                [candidate_id.to_string()],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .ok_or(MemoryError::PlanMissing(candidate_id))?;
        let plan: ExecutionPlan = serde_json::from_str(&source)?;
        plan.verify_hash()
            .map_err(|error| MemoryError::PlanInvalid(error.to_string()))?;
        Ok(plan)
    }
}

fn read_entry(connection: &Connection, id: ObjectId) -> Result<MemoryEntry, MemoryError> {
    let row = connection.query_row(
        "SELECT run_id, candidate_id, family_fingerprint, mechanism_tags_json,
                status, summary, failure_class, evidence_refs_json, created_at_ns
         FROM research_memory WHERE id = ?1",
        [id.to_string()],
        |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, Option<String>>(6)?,
                row.get::<_, String>(7)?,
                row.get::<_, i64>(8)?,
            ))
        },
    )?;
    Ok(MemoryEntry {
        id,
        run_id: parse_object_id(row.0)?,
        candidate_id: row.1.map(parse_object_id).transpose()?,
        family_fingerprint: row.2.map(parse_hash).transpose()?,
        mechanism_tags: serde_json::from_str(&row.3)?,
        status: row.4,
        summary: row.5,
        failure_class: row
            .6
            .map(|value| FailureClass::parse(&value).ok_or(MemoryError::CorruptState(value)))
            .transpose()?,
        evidence_refs: serde_json::from_str(&row.7)?,
        created_at: TimestampNs::from_unix_nanos(row.8),
    })
}

fn now() -> Result<TimestampNs, MemoryError> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| MemoryError::Clock)?
        .as_nanos();
    Ok(TimestampNs::from_unix_nanos(
        i64::try_from(nanos).map_err(|_| MemoryError::IntegerOverflow)?,
    ))
}

fn parse_object_id(value: String) -> Result<ObjectId, MemoryError> {
    ObjectId::from_str(&value).map_err(|_| MemoryError::CorruptIdentity(value))
}

fn parse_hash(value: String) -> Result<ContentHash, MemoryError> {
    ContentHash::from_str(&value).map_err(|_| MemoryError::CorruptIdentity(value))
}

/// Research-memory persistence failure.
#[derive(Debug, Error)]
pub enum MemoryError {
    #[error("research memory SQLite failed: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("research memory JSON failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("corrupt research memory identity '{0}'")]
    CorruptIdentity(String),
    #[error("corrupt research memory state '{0}'")]
    CorruptState(String),
    #[error("system clock is before Unix epoch")]
    Clock,
    #[error("research memory integer overflow")]
    IntegerOverflow,
    #[error("checkpoint disappeared after save")]
    CheckpointMissing,
    #[error("candidate {0} already has a different immutable plan")]
    PlanConflict(ObjectId),
    #[error("candidate {0} has no persisted plan")]
    PlanMissing(ObjectId),
    #[error("persisted candidate plan is invalid: {0}")]
    PlanInvalid(String),
}
