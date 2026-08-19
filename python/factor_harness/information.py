"""News and policy event interfaces backed by Rust point-in-time semantics."""

from __future__ import annotations

import json
from typing import Any

from . import _native


def _encode(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def query_information_events(
    events: list[dict[str, Any]],
    links: list[dict[str, Any]],
    signals: list[dict[str, Any]],
    request: dict[str, Any],
) -> list[dict[str, Any]]:
    """Return latest news/policy revisions visible at the requested decision time.

    This JSON API is intended for research preflight and small diagnostic inputs.
    Production data remains in sealed Arrow/Parquet snapshots.
    """

    result = json.loads(
        _native.information_query(
            _encode(events), _encode(links), _encode(signals), _encode(request)
        )
    )
    assert isinstance(result, list)
    return result


def information_store_hash(
    events: list[dict[str, Any]],
    links: list[dict[str, Any]],
    signals: list[dict[str, Any]],
) -> str:
    """Return the Rust-owned canonical identity for a validated event fact set."""

    result = _native.information_store_hash(_encode(events), _encode(links), _encode(signals))
    assert isinstance(result, str)
    return result


def summarize_information_events(
    events: list[dict[str, Any]],
    links: list[dict[str, Any]],
    signals: list[dict[str, Any]],
    request: dict[str, Any],
) -> dict[str, Any]:
    """Return Agent-safe event aggregates without raw headline or signal rows."""

    result = json.loads(
        _native.information_summarize(
            _encode(events), _encode(links), _encode(signals), _encode(request)
        )
    )
    assert isinstance(result, dict)
    return result


def materialize_information_feature(
    events: list[dict[str, Any]],
    links: list[dict[str, Any]],
    signals: list[dict[str, Any]],
    plan: dict[str, Any],
    decision_points: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Aggregate immutable event signals into PIT-safe instrument/time factor inputs."""

    result = json.loads(
        _native.information_materialize(
            _encode(events),
            _encode(links),
            _encode(signals),
            _encode(plan),
            _encode(decision_points),
        )
    )
    assert isinstance(result, list)
    return result
