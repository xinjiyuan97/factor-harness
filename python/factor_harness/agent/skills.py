"""Versioned, content-addressed research skills for model adapters.

Skills are guidance and tool allowlists. They never execute code or bypass the Rust
Agent Gateway, which remains the authority for capabilities, budgets, Evidence, and
promotion.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..contracts import content_hash as hash_content

_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9-]{1,63}$")
_VERSION_PATTERN = re.compile(r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$")
_TAG_PATTERN = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")
_TOOL_PATTERN = re.compile(r"^[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$")
_CAPABILITY_PATTERN = re.compile(r"^[a-z][a-z0-9_]*:[a-z][a-z0-9_]*$")
_RESOURCE_PATTERN = re.compile(r"^[a-z][a-z0-9_-]*:[^@\s]+@[^@\s]+$")

KNOWN_CAPABILITIES = frozenset(
    {
        "research:get_context",
        "catalog:read_summary",
        "memory:search",
        "candidate:compile",
        "mining:optimize",
        "mining:analyze",
        "mining:fit_model",
        "hft:replay",
        "hft:simulate",
        "experiment:screen",
        "experiment:selection",
        "experiment:locked_test",
        "candidate:decide",
        "report:generate",
    }
)

_MANIFEST_FIELDS = frozenset(
    {
        "schema_version",
        "name",
        "version",
        "description",
        "domains",
        "mechanism_tags",
        "allowed_tools",
        "required_capabilities",
        "resource_refs",
        "instructions",
    }
)


class SkillRegistryError(ValueError):
    """Base class for deterministic Skill registry configuration failures."""


class SkillValidationError(SkillRegistryError):
    """A Skill manifest violates the strict v1 contract."""


class SkillConflictError(SkillRegistryError):
    """The same Skill name/version was registered with different content."""


@dataclass(frozen=True, slots=True)
class SkillManifest:
    """One immutable research Skill manifest."""

    schema_version: str
    name: str
    version: str
    description: str
    domains: tuple[str, ...]
    mechanism_tags: tuple[str, ...]
    allowed_tools: tuple[str, ...]
    required_capabilities: tuple[str, ...]
    resource_refs: tuple[str, ...]
    instructions: str

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> SkillManifest:
        """Validate and canonicalize one strict manifest object."""

        if not isinstance(value, Mapping):
            raise SkillValidationError("Skill manifest must be an object")
        unknown = set(value) - _MANIFEST_FIELDS
        missing = _MANIFEST_FIELDS - set(value)
        if unknown:
            raise SkillValidationError(
                f"Skill manifest contains unknown fields: {', '.join(sorted(unknown))}"
            )
        if missing:
            raise SkillValidationError(
                f"Skill manifest is missing fields: {', '.join(sorted(missing))}"
            )

        schema_version = _required_string(value, "schema_version", maximum=16)
        if schema_version != "1.0":
            raise SkillValidationError("Skill schema_version must be '1.0'")
        name = _required_string(value, "name", maximum=64)
        if not _NAME_PATTERN.fullmatch(name):
            raise SkillValidationError("Skill name must match ^[a-z][a-z0-9-]{1,63}$")
        version = _required_string(value, "version", maximum=32)
        if not _VERSION_PATTERN.fullmatch(version):
            raise SkillValidationError("Skill version must be strict major.minor.patch")
        description = _required_string(value, "description", maximum=1024)
        instructions = _required_string(value, "instructions", maximum=16_384)

        domains = _string_tuple(value, "domains", _TAG_PATTERN, maximum_items=32)
        mechanism_tags = _string_tuple(
            value, "mechanism_tags", _TAG_PATTERN, maximum_items=64
        )
        allowed_tools = _string_tuple(
            value, "allowed_tools", _TOOL_PATTERN, minimum_items=1, maximum_items=64
        )
        required_capabilities = _string_tuple(
            value,
            "required_capabilities",
            _CAPABILITY_PATTERN,
            maximum_items=len(KNOWN_CAPABILITIES),
        )
        unknown_capabilities = set(required_capabilities) - KNOWN_CAPABILITIES
        if unknown_capabilities:
            raise SkillValidationError(
                "Skill contains unknown capabilities: "
                + ", ".join(sorted(unknown_capabilities))
            )
        resource_refs = _string_tuple(
            value, "resource_refs", _RESOURCE_PATTERN, maximum_items=64
        )
        return cls(
            schema_version=schema_version,
            name=name,
            version=version,
            description=description,
            domains=domains,
            mechanism_tags=mechanism_tags,
            allowed_tools=allowed_tools,
            required_capabilities=required_capabilities,
            resource_refs=resource_refs,
            instructions=instructions,
        )

    @classmethod
    def from_json(cls, source: str) -> SkillManifest:
        """Parse one JSON manifest without accepting non-object roots."""

        try:
            value = json.loads(source)
        except json.JSONDecodeError as error:
            raise SkillValidationError(f"Skill manifest is not valid JSON: {error}") from error
        if not isinstance(value, dict):
            raise SkillValidationError("Skill manifest JSON root must be an object")
        return cls.from_dict(value)

    @property
    def reference(self) -> str:
        """Return the stable human-readable name/version reference."""

        return f"{self.name}@{self.version}"

    @property
    def content_hash(self) -> str:
        """Return the Rust canonical JSON identity of this manifest."""

        return hash_content(self.to_dict())

    @property
    def version_key(self) -> tuple[int, int, int]:
        """Return the strict semantic version as an ordering key."""

        match = _VERSION_PATTERN.fullmatch(self.version)
        if match is None:  # Construction already validates this invariant.
            raise SkillValidationError("Skill version is invalid")
        return tuple(int(part) for part in match.groups())

    def to_dict(self) -> dict[str, Any]:
        """Return the normalized manifest used for hashing and model context."""

        return {
            "schema_version": self.schema_version,
            "name": self.name,
            "version": self.version,
            "description": self.description,
            "domains": list(self.domains),
            "mechanism_tags": list(self.mechanism_tags),
            "allowed_tools": list(self.allowed_tools),
            "required_capabilities": list(self.required_capabilities),
            "resource_refs": list(self.resource_refs),
            "instructions": self.instructions,
        }


@dataclass(frozen=True, slots=True)
class SkillSnapshot:
    """An immutable, content-addressed set of Skills activated for one adapter."""

    skills: tuple[SkillManifest, ...]
    content_hash: str

    @classmethod
    def create(cls, skills: Iterable[SkillManifest]) -> SkillSnapshot:
        """Create a deterministic snapshot, rejecting duplicate Skill names."""

        ordered = tuple(sorted(skills, key=lambda item: item.reference))
        names = [skill.name for skill in ordered]
        if len(names) != len(set(names)):
            raise SkillConflictError("A Skill snapshot cannot contain two versions of one name")
        identity = hash_content(
            {
                "schema_version": "1.0",
                "skills": [
                    {"reference": skill.reference, "content_hash": skill.content_hash}
                    for skill in ordered
                ],
            }
        )
        return cls(ordered, identity)

    @property
    def allowed_tools(self) -> tuple[str, ...]:
        """Return the union of tools declared by the active Skills."""

        return tuple(sorted({tool for skill in self.skills for tool in skill.allowed_tools}))

    @property
    def required_capabilities(self) -> tuple[str, ...]:
        """Return the union of policy capabilities required by the active Skills."""

        return tuple(
            sorted(
                {
                    capability
                    for skill in self.skills
                    for capability in skill.required_capabilities
                }
            )
        )

    def to_model_context(self) -> dict[str, Any]:
        """Return the complete fact-labelled Skill context supplied to a model."""

        return {
            "schema_version": "1.0",
            "content_hash": self.content_hash,
            "skills": [
                {
                    "reference": skill.reference,
                    "content_hash": skill.content_hash,
                    "description": skill.description,
                    "domains": list(skill.domains),
                    "mechanism_tags": list(skill.mechanism_tags),
                    "allowed_tools": list(skill.allowed_tools),
                    "required_capabilities": list(skill.required_capabilities),
                    "resource_refs": list(skill.resource_refs),
                    "instructions": skill.instructions,
                }
                for skill in self.skills
            ],
        }

    def system_instructions(self) -> str:
        """Render Skills as clearly delimited, versioned model instructions."""

        sections = []
        for skill in self.skills:
            sections.append(
                "\n".join(
                    [
                        f"## Skill {skill.reference}",
                        f"Content hash: {skill.content_hash}",
                        f"Purpose: {skill.description}",
                        "Instructions:",
                        skill.instructions,
                    ]
                )
            )
        return "\n\n".join(sections)


class SkillRegistry:
    """In-process registry for strict Skill manifests loaded by trusted configuration."""

    def __init__(self) -> None:
        self._skills: dict[str, SkillManifest] = {}
        self._sources: dict[str, str | None] = {}

    @classmethod
    def from_directory(cls, root: str | Path) -> SkillRegistry:
        """Load every ``skill.json`` below a trusted configuration directory."""

        registry = cls()
        registry.load_directory(root)
        return registry

    def load_directory(self, root: str | Path) -> tuple[SkillManifest, ...]:
        """Discover and register manifests without following files outside ``root``."""

        root_path = Path(root).resolve(strict=True)
        if not root_path.is_dir():
            raise SkillRegistryError(f"Skill root is not a directory: {root_path}")
        loaded = []
        for candidate in sorted(root_path.rglob("skill.json")):
            resolved = candidate.resolve(strict=True)
            if not resolved.is_relative_to(root_path):
                raise SkillRegistryError(f"Skill manifest escapes registry root: {candidate}")
            if candidate.is_symlink() or not resolved.is_file():
                raise SkillRegistryError(f"Skill manifest must be a regular file: {candidate}")
            manifest = SkillManifest.from_json(resolved.read_text(encoding="utf-8"))
            loaded.append(self.register(manifest, source=str(resolved)))
        if not loaded:
            raise SkillRegistryError(f"No skill.json manifests found below {root_path}")
        return tuple(loaded)

    def register(
        self, manifest: SkillManifest, *, source: str | None = None
    ) -> SkillManifest:
        """Register one manifest idempotently and reject identity conflicts."""

        existing = self._skills.get(manifest.reference)
        if existing is not None:
            if existing.content_hash != manifest.content_hash:
                raise SkillConflictError(
                    f"Skill {manifest.reference} already has different content"
                )
            return existing
        self._skills[manifest.reference] = manifest
        self._sources[manifest.reference] = source
        return manifest

    def get(self, reference: str) -> SkillManifest:
        """Resolve ``name@version`` or the highest registered version of ``name``."""

        if "@" in reference:
            manifest = self._skills.get(reference)
            if manifest is None:
                raise SkillRegistryError(f"Unknown Skill reference: {reference}")
            return manifest
        candidates = [skill for skill in self._skills.values() if skill.name == reference]
        if not candidates:
            raise SkillRegistryError(f"Unknown Skill name: {reference}")
        return max(candidates, key=lambda skill: skill.version_key)

    def snapshot(self, references: Sequence[str]) -> SkillSnapshot:
        """Freeze explicitly selected Skills for a model Adapter instance."""

        if not references:
            raise SkillRegistryError("At least one Skill reference must be selected")
        return SkillSnapshot.create(self.get(reference) for reference in references)

    def select(
        self,
        *,
        domains: Sequence[str] = (),
        mechanism_tags: Sequence[str] = (),
        required_tools: Sequence[str] = (),
        limit: int = 5,
    ) -> tuple[SkillManifest, ...]:
        """Rank latest Skill versions using explicit, deterministic selectors."""

        if limit < 1:
            raise SkillRegistryError("Skill selection limit must be positive")
        domain_set = set(domains)
        tag_set = set(mechanism_tags)
        tool_set = set(required_tools)
        if not domain_set and not tag_set and not tool_set:
            return ()

        latest = {name: self.get(name) for name in {skill.name for skill in self._skills.values()}}
        ranked: list[tuple[int, str, SkillManifest]] = []
        for skill in latest.values():
            if tool_set and not tool_set.issubset(skill.allowed_tools):
                continue
            domain_matches = len(domain_set.intersection(skill.domains))
            tag_matches = len(tag_set.intersection(skill.mechanism_tags))
            if (domain_set or tag_set) and domain_matches + tag_matches == 0:
                continue
            score = domain_matches * 3 + tag_matches * 2 + len(tool_set)
            ranked.append((-score, skill.reference, skill))
        ranked.sort()
        return tuple(item[2] for item in ranked[:limit])

    def references(self) -> tuple[str, ...]:
        """Return every registered immutable reference in stable order."""

        return tuple(sorted(self._skills))

    def source(self, reference: str) -> str | None:
        """Return diagnostic source metadata for one exact registered reference."""

        manifest = self.get(reference)
        return self._sources.get(manifest.reference)


def _required_string(value: Mapping[str, Any], field: str, *, maximum: int) -> str:
    item = value[field]
    if not isinstance(item, str) or not item.strip() or len(item) > maximum:
        raise SkillValidationError(
            f"Skill field '{field}' must be a non-empty string of at most {maximum} characters"
        )
    return item


def _string_tuple(
    value: Mapping[str, Any],
    field: str,
    pattern: re.Pattern[str],
    *,
    minimum_items: int = 0,
    maximum_items: int,
) -> tuple[str, ...]:
    items = value[field]
    if not isinstance(items, list) or not minimum_items <= len(items) <= maximum_items:
        raise SkillValidationError(
            f"Skill field '{field}' must contain {minimum_items}..{maximum_items} items"
        )
    if any(not isinstance(item, str) or not pattern.fullmatch(item) for item in items):
        raise SkillValidationError(f"Skill field '{field}' contains an invalid value")
    if len(items) != len(set(items)):
        raise SkillValidationError(f"Skill field '{field}' must contain unique values")
    return tuple(sorted(items))
