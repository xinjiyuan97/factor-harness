"""Task-level Python façade for the governed Rust multi-factor engine."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from . import _native

JsonObject = Mapping[str, Any]


def _dump(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _load(value: str) -> dict[str, Any]:
    loaded = json.loads(value)
    if not isinstance(loaded, dict):
        raise TypeError("Rust mining response must be a JSON object")
    return loaded


@dataclass(frozen=True, slots=True)
class MiningClient:
    """Thin façade: Python shapes requests; Rust owns search and numerical semantics."""

    @staticmethod
    def optimize(factor_spec: JsonObject, search_plan: JsonObject) -> dict[str, Any]:
        """Generate deterministic typed parameter trials without executing them."""
        return _load(_native.mining_optimize(_dump(factor_spec), _dump(search_plan)))

    @staticmethod
    def mutate(factor_spec: JsonObject, mutation_plan: JsonObject) -> dict[str, Any]:
        """Generate compiler-accepted grammar variants and preserve rejections."""
        return _load(_native.mining_mutate(_dump(factor_spec), _dump(mutation_plan)))

    @staticmethod
    def analyze_novelty(
        series: Sequence[JsonObject], *, threshold: float
    ) -> dict[str, Any]:
        """Build the factor correlation graph, clusters, and novelty evidence."""
        return _load(_native.mining_analyze_novelty(_dump(series), threshold))

    @staticmethod
    def residualize(
        series: Sequence[JsonObject],
        *,
        target: str,
        controls: Sequence[str],
        ridge_lambda: float = 1.0e-8,
    ) -> dict[str, Any]:
        """Fit Rust ridge residualization on the caller's authorized training slice."""
        return _load(
            _native.mining_residualize(
                _dump(series), target, _dump(controls), ridge_lambda
            )
        )

    @staticmethod
    def fit_model(request: JsonObject) -> dict[str, Any]:
        """Fit an immutable equal-weight, IC-weight, or Ridge ModelArtifact."""
        return _load(_native.mining_fit_model(_dump(request)))

    @staticmethod
    def fit_walk_forward(
        request: JsonObject, folds: Sequence[JsonObject]
    ) -> dict[str, Any]:
        """Fit only on each explicit train range and predict its later validation range."""
        return _load(_native.mining_fit_walk_forward(_dump(request), _dump(folds)))
