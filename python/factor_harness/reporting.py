"""Deterministic formatting of Rust-owned research facts into report artifacts."""

from __future__ import annotations

import json
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .agent.gateway import AgentGateway


@dataclass(frozen=True, slots=True)
class ResearchReportArtifacts:
    """Paths emitted for one local research report."""

    directory: Path
    run_summary: Path
    attempt_index: Path
    evidence_index: Path
    pareto_frontier: Path
    failure_taxonomy: Path
    audit_manifest: Path
    research_report: Path


def generate_research_report(
    gateway: AgentGateway,
    run_id: str,
    output_dir: str | Path,
) -> ResearchReportArtifacts:
    """Render existing facts without recomputing metrics or allowing selective omission."""

    facts = gateway.call(
        "report.generate", {"api_version": "1.0", "run_id": run_id}
    )
    if not isinstance(facts, dict):
        raise TypeError("report.generate must return an object")
    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=True)
    run_summary = output / "run_summary.json"
    attempt_index = output / "attempt_index.json"
    evidence_index = output / "evidence_index.json"
    pareto_frontier = output / "pareto_frontier.json"
    failure_taxonomy = output / "failure_taxonomy.json"
    audit_manifest = output / "audit_manifest.json"
    research_report = output / "research_report.md"

    _write_json(
        run_summary,
        {
            "run": facts["run"],
            "budget": facts["budget"],
            "checkpoint": facts["checkpoint"],
            "candidate_count": len(facts["candidates"]),
            "experiment_count": len(facts["experiments"]),
            "attempt_count": len(facts["attempts"]),
            "decision_count": len(facts["decisions"]),
            "factor_version_count": len(facts["factor_versions"]),
            "mining_study_count": len(facts["mining_studies"]),
            "mining_trial_count": len(facts["mining_trials"]),
            "model_candidate_count": len(facts["model_candidates"]),
            "pareto_frontier_count": len(facts["pareto_frontier"]),
            "experiment_reuse_count": len(facts["experiment_reuse"]),
        },
    )
    _write_json(
        attempt_index,
        {
            "candidates": facts["candidates"],
            "experiments": facts["experiments"],
            "attempts": facts["attempts"],
            "mining_trials": facts["mining_trials"],
            "experiment_reuse": facts["experiment_reuse"],
        },
    )
    _write_json(
        evidence_index,
        [
            {
                "id": item["id"],
                "experiment_id": item["experiment_id"],
                "candidate_id": item["candidate_id"],
                "healthy": item["healthy"],
                "evidence_hash": item["bundle"]["evidence_hash"],
                "view": item["bundle"]["view"],
            }
            for item in facts["evidence"]
        ],
    )
    _write_json(
        pareto_frontier,
        {
            "policy": facts["pareto_policy"],
            "candidate_ids": facts["pareto_frontier"],
            "candidates": facts["pareto_candidates"],
        },
    )
    failures = Counter(
        item["failure_class"]
        for item in facts["memory"]
        if item.get("failure_class") is not None
    )
    _write_json(failure_taxonomy, dict(sorted(failures.items())))
    _write_json(audit_manifest, facts["audit"])
    research_report.write_text(_markdown_report(facts), encoding="utf-8")
    return ResearchReportArtifacts(
        output,
        run_summary,
        attempt_index,
        evidence_index,
        pareto_frontier,
        failure_taxonomy,
        audit_manifest,
        research_report,
    )


def _write_json(path: Path, value: object) -> None:
    path.write_text(
        json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def _markdown_report(facts: dict[str, Any]) -> str:
    run = facts["run"]
    budget = facts["budget"]
    lines = [
        f"# Research Run {run['id']}",
        "",
        f"- **Fact**: run state is `{run['state']}`.",
        f"- **Fact**: {len(facts['candidates'])} candidates were registered.",
        f"- **Fact**: {len(facts['experiments'])} experiments were recorded.",
        f"- **Fact**: {len(facts['attempts'])} immutable worker attempts were retained.",
        f"- **Fact**: {len(facts['evidence'])} Evidence records were published.",
        f"- **Fact**: {len(facts['decisions'])} evidence-backed decisions were committed.",
        f"- **Fact**: {len(facts['factor_versions'])} immutable Factor Versions were registered.",
        f"- **Fact**: {len(facts['mining_studies'])} mining studies were registered.",
        f"- **Fact**: {len(facts['mining_trials'])} optimizer trials were retained.",
        f"- **Fact**: {len(facts['model_candidates'])} combination models were registered.",
        (
            f"- **Fact**: {len(facts['pareto_frontier'])} candidates are on the current "
            f"`{facts['pareto_policy']['version']}` Pareto frontier."
        ),
        (
            f"- **Fact**: {len(facts['experiment_reuse'])} experiment idempotency/cache "
            "reuse events were retained."
        ),
        (
            "- **Fact**: experiment budget consumed "
            f"{budget['consumed']['experiments']} of {budget['total']['experiments']}."
        ),
        "",
        "## Decisions",
        "",
    ]
    if not facts["decisions"]:
        lines.append("- **Fact**: no decisions were committed.")
    for decision in facts["decisions"]:
        refs = ", ".join(decision["evidence_refs"])
        lines.append(
            f"- **Fact**: `{decision['action']}` for candidate `{decision['candidate_id']}` "
            f"references Evidence `{refs}`."
        )
        lines.append(f"  - **Interpretation**: {decision['reasoning_summary']}")
    lines.extend(["", "## Mining studies", ""])
    if not facts["mining_studies"]:
        lines.append("- **Fact**: no mining study was registered.")
    for study in facts["mining_studies"]:
        study_trials = [
            trial for trial in facts["mining_trials"] if trial["study_id"] == study["id"]
        ]
        succeeded = sum(trial["state"] == "succeeded" for trial in study_trials)
        lines.append(
            f"- **Fact**: study `{study['id']}` is `{study['state']}` at rung "
            f"{study['current_rung']}; {succeeded}/{len(study_trials)} trials succeeded."
        )
    lines.extend(
        [
            "",
            "## Next step",
            "",
            "- **Recommendation**: review policy gates and unresolved failure classes before "
            "requesting additional selection or locked-test access.",
            "",
        ]
    )
    return "\n".join(lines)
