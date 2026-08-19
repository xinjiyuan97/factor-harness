"""Research contracts and the local Rust-backed experiment client."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from . import _native


def _json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _object(source: str) -> dict[str, Any]:
    value = json.loads(source)
    if not isinstance(value, dict):
        raise TypeError("native response must be a JSON object")
    return value


@dataclass(frozen=True, slots=True)
class ValidatedContract:
    """A normalized contract and its Rust-computed content identity."""

    document: dict[str, Any]
    content_hash: str


class LabelBuilder:
    """Build a forward label without exposing label data to factor execution."""

    def __init__(
        self,
        name: str,
        *,
        clock: str,
        observation_price: dict[str, Any],
        horizon: dict[str, Any],
        target_price: dict[str, Any],
        return_kind: str = "simple",
        session_crossing: str = "invalidate",
        censor_policy: str = "mark_invalid",
        minimum_quote_age: str = "0ns",
    ) -> None:
        self._document = {
            "schema_version": "1.0",
            "name": name,
            "clock": {"kind": clock},
            "observation_price": observation_price,
            "horizon": horizon,
            "target_price": target_price,
            "return_kind": return_kind,
            "session_crossing": session_crossing,
            "censor_policy": censor_policy,
            "minimum_quote_age": minimum_quote_age,
        }

    def build(self) -> ValidatedContract:
        """Validate and hash the contract in Rust."""

        result = _object(_native.validate_label_spec(_json(self._document)))
        return ValidatedContract(result["spec"], result["content_hash"])

    def compute(self, observations: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Compute labels in the Rust Label Engine."""

        values = json.loads(_native.compute_labels(_json(self._document), _json(observations)))
        if not isinstance(values, list):
            raise TypeError("native label response must be a JSON array")
        return values


class SplitPlanBuilder:
    """Validate and freeze a governed exploration/selection/locked-test split."""

    def __init__(
        self,
        name: str,
        *,
        calendar_ref: str,
        segments: dict[str, Any],
        walk_forward: dict[str, Any],
        purge: str,
        embargo: str,
    ) -> None:
        self._document = {
            "schema_version": "1.0",
            "name": name,
            "calendar_ref": calendar_ref,
            "segments": segments,
            "walk_forward": walk_forward,
            "purge": purge,
            "embargo": embargo,
        }

    def build(self) -> ValidatedContract:
        """Validate split ranges and compute their Rust content identity."""

        result = _object(_native.validate_split_plan(_json(self._document)))
        return ValidatedContract(result["plan"], result["content_hash"])


class EvaluationPlanBuilder:
    """Validate and freeze a metric/sample/gate evaluation recipe."""

    def __init__(
        self,
        name: str,
        *,
        label_spec_ref: str,
        sample_policy: dict[str, Any],
        metrics: list[dict[str, Any]],
        robustness: dict[str, Any] | None = None,
        hard_gates: list[dict[str, Any]] | None = None,
    ) -> None:
        self._document = {
            "schema_version": "1.0",
            "name": name,
            "label_spec_ref": label_spec_ref,
            "sample_policy": sample_policy,
            "metrics": metrics,
            "hard_gates": hard_gates or [],
        }
        if robustness is not None:
            self._document["robustness"] = robustness

    def build(self) -> ValidatedContract:
        """Validate metrics/gates and compute their Rust content identity."""

        result = _object(_native.validate_evaluation_plan(_json(self._document)))
        return ValidatedContract(result["plan"], result["content_hash"])


@dataclass(frozen=True, slots=True)
class ExperimentHandle:
    """Small immutable status view returned by the local client."""

    data: dict[str, Any]

    @property
    def id(self) -> str:
        return str(self.data["id"])

    @property
    def state(self) -> str:
        return str(self.data["state"])


@dataclass(frozen=True, slots=True)
class ExperimentReport:
    """Evidence, lineage, and budget facts for one experiment."""

    data: dict[str, Any]


class ResearchClient:
    """Local Python control plane that delegates all state transitions to Rust."""

    def __init__(self, workspace: Path) -> None:
        self.workspace = workspace.resolve()
        self.workspace.mkdir(parents=True, exist_ok=True)
        self.database_path = self.workspace / "metadata.sqlite"

    @classmethod
    def local(cls, workspace: str | Path) -> ResearchClient:
        """Open a local WAL-backed Factor Harness workspace."""

        return cls(Path(workspace))

    def _paths(self) -> tuple[str, str]:
        return str(self.database_path), str(self.workspace)

    def register_snapshot(
        self,
        manifest: dict[str, Any],
        *,
        actor: str = "python-client",
        trace_id: str = "python-register-snapshot",
        idempotency_key: str,
    ) -> dict[str, Any]:
        """Verify and register one sealed dataset manifest through the Rust data plane."""

        request = {
            "manifest": manifest,
            "actor": actor,
            "trace_id": trace_id,
            "idempotency_key": idempotency_key,
        }
        return _object(
            _native.experiment_register_data_snapshot(*self._paths(), _json(request))
        )

    def register_snapshot_set(
        self,
        manifest: dict[str, Any],
        *,
        actor: str = "python-client",
        trace_id: str = "python-register-snapshot-set",
        idempotency_key: str,
    ) -> dict[str, Any]:
        """Register an immutable set of already verified dataset snapshots."""

        request = {
            "manifest": manifest,
            "actor": actor,
            "trace_id": trace_id,
            "idempotency_key": idempotency_key,
        }
        return _object(
            _native.experiment_register_data_snapshot_set(
                *self._paths(), _json(request)
            )
        )

    def materialize_golden_snapshots(self, source_dir: str | Path) -> dict[str, Any]:
        """Materialize, verify, seal, and register the checked-in market fixtures."""

        return _object(
            _native.experiment_materialize_golden_snapshots(
                *self._paths(), str(Path(source_dir).resolve())
            )
        )

    def snapshot(self, snapshot_id: str) -> dict[str, Any]:
        """Read a registered dataset snapshot and its health projection."""

        return _object(
            _native.experiment_get_data_snapshot(*self._paths(), snapshot_id)
        )

    def snapshot_set(self, snapshot_set_id: str) -> dict[str, Any]:
        """Read a registered immutable snapshot set and its health projection."""

        return _object(
            _native.experiment_get_data_snapshot_set(*self._paths(), snapshot_set_id)
        )

    def create_run(self, request: dict[str, Any]) -> dict[str, Any]:
        """Create an idempotent research run and budget."""

        return _object(_native.experiment_create_run(*self._paths(), _json(request)))

    def create_candidate(self, request: dict[str, Any]) -> dict[str, Any]:
        """Register an immutable compiled candidate."""

        return _object(_native.experiment_create_candidate(*self._paths(), _json(request)))

    def screen(
        self,
        request: dict[str, Any],
        *,
        grant: dict[str, Any] | None = None,
    ) -> ExperimentHandle:
        """Authorize, reserve budget, and create an asynchronous experiment."""

        grant = grant or {
            "actor": "python-client",
            "capabilities": ["experiment_screen"],
            "selection": {"max_family_accesses": 0, "max_total_accesses": 0},
            "locked_test": {"max_family_accesses": 0, "max_total_accesses": 0},
        }
        result = _native.experiment_screen(*self._paths(), _json(grant), _json(request))
        return ExperimentHandle(_object(result))

    def begin_attempt(self, request: dict[str, Any]) -> dict[str, Any]:
        """Start one idempotent worker attempt."""

        return _object(_native.experiment_begin_attempt(*self._paths(), _json(request)))

    def commit(self, request: dict[str, Any]) -> ExperimentHandle:
        """Commit a verified artifact and executor evidence atomically."""

        return ExperimentHandle(
            _object(_native.experiment_commit(*self._paths(), _json(request)))
        )

    def status(self, experiment_id: str) -> ExperimentHandle:
        """Read current experiment state."""

        return ExperimentHandle(
            _object(_native.experiment_status(*self._paths(), experiment_id))
        )

    def cancel(
        self,
        experiment_id: str,
        *,
        reason: str,
        actor: str,
        idempotency_key: str,
    ) -> ExperimentHandle:
        """Cooperatively cancel an experiment and release its reservation."""

        request = {
            "experiment_id": experiment_id,
            "reason": reason,
            "actor": actor,
            "idempotency_key": idempotency_key,
        }
        return ExperimentHandle(
            _object(_native.experiment_cancel(*self._paths(), _json(request)))
        )

    def decide(self, request: dict[str, Any]) -> dict[str, Any]:
        """Append a non-promotion decision referencing healthy succeeded evidence."""

        return _object(_native.experiment_decide(*self._paths(), _json(request)))

    def factor_version(self, factor_version_id: str) -> dict[str, Any]:
        """Read one immutable Factor Version and all promotion lineage."""

        return _object(
            _native.experiment_factor_version(*self._paths(), factor_version_id)
        )

    def factor_versions(self, run_id: str) -> list[dict[str, Any]]:
        """List distinct Factor Versions promoted by a research run."""

        result = json.loads(
            _native.experiment_factor_versions_for_run(*self._paths(), run_id)
        )
        if not isinstance(result, list) or not all(
            isinstance(item, dict) for item in result
        ):
            raise TypeError("native Factor Version list must be an array of objects")
        return result

    def transition_factor_version(
        self,
        factor_version_id: str,
        *,
        state: str,
        reason: str,
        actor: str,
        trace_id: str,
        idempotency_key: str,
    ) -> dict[str, Any]:
        """Deprecate or archive a Factor Version without changing semantic identity."""

        request = {
            "factor_version_id": factor_version_id,
            "state": state,
            "reason": reason,
            "actor": actor,
            "trace_id": trace_id,
            "idempotency_key": idempotency_key,
        }
        return _object(
            _native.experiment_transition_factor_version(
                *self._paths(), _json(request)
            )
        )

    def report(self, experiment_id: str) -> ExperimentReport:
        """Read experiment, evidence, and budget facts without recomputation."""

        return ExperimentReport(
            _object(_native.experiment_report(*self._paths(), experiment_id))
        )
