"""Stable contract helpers implemented by the Rust core."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from . import _native


@dataclass(frozen=True, slots=True)
class CanonicalDocument:
    """A canonical JSON document and its content identity."""

    json: str
    content_hash: str

    @classmethod
    def from_value(cls, value: Any) -> CanonicalDocument:
        source = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        canonical = _native.canonical_json(source)
        return cls(json=canonical, content_hash=_native.content_hash_json(source))


@dataclass(frozen=True, slots=True)
class SchemaDocument:
    """Validated Factor Harness schema metadata."""

    schema_id: str
    version: str
    fingerprint: str

    @classmethod
    def parse(cls, value: Any) -> SchemaDocument:
        source = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        schema_id, version, fingerprint = _native.inspect_schema(source)
        return cls(schema_id=schema_id, version=version, fingerprint=fingerprint)


def builtin_data_schemas() -> list[dict[str, Any]]:
    """Return Rust-owned Arrow dataset contracts for inspection."""

    result = json.loads(_native.builtin_data_schemas())
    assert isinstance(result, list)
    return result


def point_in_time_join(
    left: list[dict[str, Any]], right: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Run the Rust PIT join on small diagnostic rows.

    Production-sized inputs use the Arrow execution interface; this JSON helper is
    intended for research assertions and Agent-generated preflight checks.
    """

    result = json.loads(
        _native.point_in_time_join(
            json.dumps(left, ensure_ascii=False, separators=(",", ":")),
            json.dumps(right, ensure_ascii=False, separators=(",", ":")),
        )
    )
    assert isinstance(result, list)
    return result


def canonicalize(value: Any) -> str:
    """Return Factor Harness canonical JSON v1."""

    return CanonicalDocument.from_value(value).json


def content_hash(value: Any) -> str:
    """Return the BLAKE3 identity of canonical JSON."""

    return CanonicalDocument.from_value(value).content_hash


def new_object_id() -> str:
    """Create a time-ordered UUIDv7 object ID."""

    return _native.new_object_id()
