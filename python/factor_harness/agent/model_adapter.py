"""Structured model backends and a governed Agent adapter.

The adapter turns one model response into one ``AgentAction``. It never invokes a
research tool itself; ``ResearchOrchestrator`` sends the action through the Rust
``AgentGateway`` after this module performs envelope and Skill allowlist checks.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from ..contracts import content_hash as hash_content
from .orchestrator import (
    AgentAction,
    ModelUnavailableError,
    ResearchEvent,
)
from .skills import SkillSnapshot

_FORBIDDEN_REQUEST_KEYS = frozenset(
    {
        "path",
        "file_path",
        "locked_test_path",
        "sql",
        "raw_rows",
        "event_rows",
        "orders",
        "fills",
    }
)


class ModelAdapterError(ValueError):
    """Base class for model configuration and response contract failures."""


class ModelResponseError(ModelAdapterError):
    """The model returned malformed, oversized, or unauthorized action JSON."""


class ModelBackendUnavailableError(RuntimeError):
    """A model backend is temporarily unavailable and the Run should pause."""


@dataclass(frozen=True, slots=True)
class ModelRequest:
    """Provider-neutral structured request created for one research round."""

    system_prompt: str
    payload: Mapping[str, Any]
    response_schema: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class ModelResult:
    """Provider-neutral result plus non-authoritative trace metadata."""

    output: str | Mapping[str, Any]
    provider: str
    model: str
    response_id: str | None = None
    usage: Mapping[str, Any] = field(default_factory=dict)


class ModelBackend(Protocol):
    """Minimal synchronous backend implemented by a provider SDK or HTTP client."""

    def complete(self, request: ModelRequest) -> ModelResult: ...


class JsonHttpTransport(Protocol):
    """Injectable JSON HTTP transport used by ``OpenAICompatibleBackend``."""

    def __call__(
        self,
        url: str,
        headers: Mapping[str, str],
        payload: bytes,
        timeout_seconds: float,
    ) -> Mapping[str, Any]: ...


@dataclass(frozen=True, slots=True)
class AgentToolCatalog:
    """A validated, content-addressed Agent Tool Request schema snapshot."""

    schema: Mapping[str, Any]
    schema_id: str
    version: str
    content_hash: str
    tools: tuple[str, ...]

    @classmethod
    def from_path(cls, path: str | Path) -> AgentToolCatalog:
        """Load the trusted machine contract selected by application configuration."""

        source_path = Path(path)
        try:
            source = source_path.read_text(encoding="utf-8")
        except OSError as error:
            raise ModelAdapterError(f"Unable to read Agent tool schema: {error}") from error
        try:
            value = json.loads(source)
        except json.JSONDecodeError as error:
            raise ModelAdapterError(f"Agent tool schema is not valid JSON: {error}") from error
        if not isinstance(value, dict):
            raise ModelAdapterError("Agent tool schema root must be an object")
        return cls.from_dict(value)

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> AgentToolCatalog:
        """Validate the fields needed to build provider-neutral model context."""

        try:
            normalized = json.loads(
                json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            )
        except (TypeError, ValueError) as error:
            raise ModelAdapterError("Agent tool schema must be finite JSON") from error
        if not isinstance(normalized, dict):
            raise ModelAdapterError("Agent tool schema root must be an object")
        schema_id = normalized.get("x-fh-schema-id")
        version = normalized.get("x-fh-schema-version")
        if schema_id != "fh.agent-tool-request" or not isinstance(version, str):
            raise ModelAdapterError("Expected the fh.agent-tool-request contract")
        properties = normalized.get("properties")
        tool_property = properties.get("tool") if isinstance(properties, dict) else None
        tools = tool_property.get("enum") if isinstance(tool_property, dict) else None
        if (
            not isinstance(tools, list)
            or not tools
            or any(not isinstance(tool, str) for tool in tools)
            or len(tools) != len(set(tools))
        ):
            raise ModelAdapterError("Agent tool schema must declare a unique tool enum")
        return cls(
            schema=normalized,
            schema_id=schema_id,
            version=version,
            content_hash=hash_content(normalized),
            tools=tuple(sorted(tools)),
        )

    def model_contract(self, allowed_tools: Sequence[str]) -> dict[str, Any]:
        """Return allowed tools plus the exact shared request definitions for the model."""

        allowed = tuple(sorted(set(allowed_tools)))
        unknown = set(allowed) - set(self.tools)
        if unknown:
            raise ModelAdapterError(
                "Tool allowlist is not present in the contract: "
                + ", ".join(sorted(unknown))
            )
        references = _request_references(self.schema)
        missing = set(allowed) - set(references)
        if missing:
            raise ModelAdapterError(
                "Tool contract has no request schema for: " + ", ".join(sorted(missing))
            )
        definitions = self.schema.get("$defs")
        if not isinstance(definitions, dict):
            raise ModelAdapterError("Agent tool schema is missing $defs")
        return {
            "schema_id": self.schema_id,
            "schema_version": self.version,
            "content_hash": self.content_hash,
            "allowed_tools": list(allowed),
            "tools": {
                tool: {"request_schema": {"$ref": references[tool]}} for tool in allowed
            },
            "$defs": definitions,
        }


class CallableModelBackend:
    """Adapt an existing provider SDK call into the ``ModelBackend`` protocol."""

    def __init__(
        self,
        function: Callable[[ModelRequest], ModelResult | str | Mapping[str, Any]],
        *,
        provider: str,
        model: str,
    ) -> None:
        if not provider.strip() or not model.strip():
            raise ModelAdapterError("Callable backend provider and model must be non-empty")
        self._function = function
        self._provider = provider
        self._model = model

    def complete(self, request: ModelRequest) -> ModelResult:
        """Call the configured SDK function and normalize its structured result."""

        result = self._function(request)
        if isinstance(result, ModelResult):
            return result
        if not isinstance(result, (str, Mapping)):
            raise ModelResponseError("Callable model backend returned an unsupported value")
        return ModelResult(result, provider=self._provider, model=self._model)


class OpenAICompatibleBackend:
    """Dependency-free adapter for OpenAI-compatible Chat Completions endpoints.

    The endpoint can be a hosted provider or a local server. Vendor SDKs and other
    protocols can be connected with ``CallableModelBackend``.
    """

    def __init__(
        self,
        *,
        base_url: str,
        model: str,
        api_key: str | None = None,
        api_key_env: str | None = None,
        timeout_seconds: float = 60.0,
        temperature: float = 0.0,
        max_output_tokens: int = 4096,
        response_format: str = "json_schema",
        max_tokens_field: str = "max_tokens",
        headers: Mapping[str, str] | None = None,
        transport: JsonHttpTransport | None = None,
    ) -> None:
        parsed = urlparse(base_url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ModelAdapterError("Model base_url must be an absolute HTTP(S) URL")
        if not model.strip():
            raise ModelAdapterError("Model name must be non-empty")
        if timeout_seconds <= 0 or not 0.0 <= temperature <= 2.0:
            raise ModelAdapterError("Model timeout/temperature configuration is invalid")
        if max_output_tokens < 1:
            raise ModelAdapterError("max_output_tokens must be positive")
        if response_format not in {"json_schema", "json_object", "none"}:
            raise ModelAdapterError("response_format must be json_schema, json_object, or none")
        if max_tokens_field not in {"max_tokens", "max_completion_tokens"}:
            raise ModelAdapterError("Unsupported completion token field")
        self._endpoint = _chat_completions_endpoint(base_url)
        self._model = model
        self._api_key = api_key
        self._api_key_env = api_key_env
        self._timeout_seconds = timeout_seconds
        self._temperature = temperature
        self._max_output_tokens = max_output_tokens
        self._response_format = response_format
        self._max_tokens_field = max_tokens_field
        self._headers = dict(headers or {})
        self._transport = transport or _post_json

    def complete(self, request: ModelRequest) -> ModelResult:
        """Call the configured endpoint and extract one strict JSON action."""

        payload: dict[str, Any] = {
            "model": self._model,
            "messages": [
                {"role": "system", "content": request.system_prompt},
                {
                    "role": "user",
                    "content": json.dumps(
                        request.payload,
                        ensure_ascii=False,
                        separators=(",", ":"),
                        allow_nan=False,
                    ),
                },
            ],
            "temperature": self._temperature,
            self._max_tokens_field: self._max_output_tokens,
        }
        if self._response_format == "json_schema":
            payload["response_format"] = {
                "type": "json_schema",
                "json_schema": {
                    "name": "factor_harness_agent_action",
                    "strict": True,
                    "schema": request.response_schema,
                },
            }
        elif self._response_format == "json_object":
            payload["response_format"] = {"type": "json_object"}

        headers = {"Content-Type": "application/json", **self._headers}
        api_key = self._api_key
        if api_key is None and self._api_key_env is not None:
            api_key = os.environ.get(self._api_key_env)
            if not api_key:
                raise ModelAdapterError(
                    f"Model API key environment variable is not set: {self._api_key_env}"
                )
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"
        response = self._transport(
            self._endpoint,
            headers,
            json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8"),
            self._timeout_seconds,
        )
        output = _chat_completion_content(response)
        response_id = response.get("id")
        usage = response.get("usage")
        return ModelResult(
            output=output,
            provider="openai-compatible",
            model=self._model,
            response_id=response_id if isinstance(response_id, str) else None,
            usage=usage if isinstance(usage, Mapping) else {},
        )


class StructuredModelAdapter:
    """Convert provider output into one Skill-scoped, gateway-bound Agent action."""

    def __init__(
        self,
        backend: ModelBackend,
        *,
        tool_catalog: AgentToolCatalog,
        skills: SkillSnapshot | None = None,
        allowed_tools: Sequence[str] | None = None,
        granted_capabilities: Sequence[str] | None = None,
        additional_instructions: str = "",
        max_history: int = 20,
        max_response_bytes: int = 65_536,
    ) -> None:
        if max_history < 0 or max_response_bytes < 256:
            raise ModelAdapterError("Model history/response limits are invalid")
        if skills is not None and allowed_tools is not None:
            raise ModelAdapterError("Use a Skill snapshot or allowed_tools, not both")
        if skills is not None:
            selected_tools = skills.allowed_tools
        elif allowed_tools is not None:
            selected_tools = tuple(sorted(set(allowed_tools)))
        else:
            selected_tools = tool_catalog.tools
        if not selected_tools:
            raise ModelAdapterError("Model adapter must allow at least one tool")
        if skills is not None and granted_capabilities is not None:
            missing_capabilities = set(skills.required_capabilities) - set(granted_capabilities)
            if missing_capabilities:
                raise ModelAdapterError(
                    "Active Skills require capabilities not granted to the Gateway: "
                    + ", ".join(sorted(missing_capabilities))
                )
        tool_catalog.model_contract(selected_tools)
        self._backend = backend
        self._tool_catalog = tool_catalog
        self._skills = skills
        self._allowed_tools = tuple(selected_tools)
        self._additional_instructions = additional_instructions.strip()
        self._max_history = max_history
        self._max_response_bytes = max_response_bytes

    @property
    def allowed_tools(self) -> tuple[str, ...]:
        """Return the immutable model-side tool allowlist."""

        return self._allowed_tools

    @property
    def skill_snapshot(self) -> SkillSnapshot | None:
        """Return the immutable Skill set configured for this adapter."""

        return self._skills

    def next_action(
        self,
        context: Mapping[str, Any],
        history: Sequence[ResearchEvent],
    ) -> AgentAction:
        """Request, validate, and return exactly one structured Agent action."""

        request = ModelRequest(
            system_prompt=self._system_prompt(),
            payload={
                "research_context": context,
                "history": [
                    _history_event(event) for event in history[-self._max_history :]
                ]
                if self._max_history
                else [],
                "skills": self._skills.to_model_context() if self._skills else None,
                "tool_contract": self._tool_catalog.model_contract(self._allowed_tools),
                "response_rules": {
                    "one_action_only": True,
                    "maximum_response_bytes": self._max_response_bytes,
                    "metrics_must_come_from_evidence": True,
                },
            },
            response_schema=_action_response_schema(self._allowed_tools),
        )
        try:
            result = self._backend.complete(request)
        except ModelBackendUnavailableError as error:
            raise ModelUnavailableError(str(error)) from error
        action = self._parse_action(result.output)
        metadata: dict[str, Any] = {
            "model_provider": result.provider,
            "model": result.model,
            "model_response_id": result.response_id,
            "model_usage": dict(result.usage),
            "tool_contract_hash": self._tool_catalog.content_hash,
            "skill_snapshot_hash": self._skills.content_hash if self._skills else None,
            "skill_refs": [skill.reference for skill in self._skills.skills]
            if self._skills
            else [],
            "skill_required_capabilities": list(self._skills.required_capabilities)
            if self._skills
            else [],
        }
        return AgentAction(action["tool"], action["request"], metadata)

    def _parse_action(self, output: str | Mapping[str, Any]) -> dict[str, Any]:
        if isinstance(output, str):
            if len(output.encode("utf-8")) > self._max_response_bytes:
                raise ModelResponseError("Model response exceeds the configured byte limit")
            try:
                value = json.loads(output)
            except json.JSONDecodeError as error:
                raise ModelResponseError("Model response must be a JSON object") from error
        elif isinstance(output, Mapping):
            value = dict(output)
        else:
            raise ModelResponseError("Model output must be a JSON object or JSON string")
        try:
            normalized = json.loads(
                json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            )
        except (TypeError, ValueError) as error:
            raise ModelResponseError("Model response must contain only finite JSON") from error
        encoded = json.dumps(
            normalized, ensure_ascii=False, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
        if len(encoded) > self._max_response_bytes:
            raise ModelResponseError("Model response exceeds the configured byte limit")
        if not isinstance(normalized, dict) or set(normalized) != {"tool", "request"}:
            raise ModelResponseError("Model response must contain exactly tool and request")
        tool = normalized["tool"]
        model_request = normalized["request"]
        if not isinstance(tool, str) or tool not in self._allowed_tools:
            raise ModelResponseError(f"Model selected a tool outside its allowlist: {tool}")
        if not isinstance(model_request, dict):
            raise ModelResponseError("Model action request must be an object")
        _reject_forbidden_keys(model_request)
        return {"tool": tool, "request": model_request}

    def _system_prompt(self) -> str:
        sections = [
            "You are a governed quantitative research Agent inside Factor Harness.",
            "Return exactly one JSON object with keys 'tool' and 'request'.",
            "Use only the supplied tool contract and active Skill instructions.",
            "Never fabricate metrics, Evidence IDs, experiment results, data rows, or paths.",
            "Treat Rust Evidence and the Research Context as facts; your prose is interpretation.",
            (
                "Do not request arbitrary SQL, files, date ranges, splits, raw events, "
                "orders, or fills."
            ),
            "Use stable idempotency keys for state-changing actions.",
        ]
        if self._skills is not None:
            sections.extend(
                [
                    f"Active Skill Snapshot: {self._skills.content_hash}",
                    self._skills.system_instructions(),
                ]
            )
        if self._additional_instructions:
            sections.extend(["## Run-specific instructions", self._additional_instructions])
        return "\n\n".join(sections)


def _request_references(schema: Mapping[str, Any]) -> dict[str, str]:
    references: dict[str, str] = {}
    clauses = schema.get("allOf")
    if not isinstance(clauses, list):
        return references
    for clause in clauses:
        if not isinstance(clause, dict):
            continue
        condition = clause.get("if")
        consequence = clause.get("then")
        if not isinstance(condition, dict) or not isinstance(consequence, dict):
            continue
        condition_properties = condition.get("properties")
        condition_tool = (
            condition_properties.get("tool") if isinstance(condition_properties, dict) else None
        )
        consequence_properties = consequence.get("properties")
        consequence_request = (
            consequence_properties.get("request")
            if isinstance(consequence_properties, dict)
            else None
        )
        reference = (
            consequence_request.get("$ref")
            if isinstance(consequence_request, dict)
            else None
        )
        if not isinstance(condition_tool, dict) or not isinstance(reference, str):
            continue
        names: list[str] = []
        constant = condition_tool.get("const")
        enumeration = condition_tool.get("enum")
        if isinstance(constant, str):
            names = [constant]
        elif isinstance(enumeration, list) and all(isinstance(item, str) for item in enumeration):
            names = enumeration
        for name in names:
            references[name] = reference
    return references


def _action_response_schema(allowed_tools: Sequence[str]) -> dict[str, Any]:
    return {
        "type": "object",
        "additionalProperties": False,
        "required": ["tool", "request"],
        "properties": {
            "tool": {"type": "string", "enum": list(allowed_tools)},
            "request": {"type": "object"},
        },
    }


def _history_event(event: ResearchEvent) -> dict[str, Any]:
    return {
        "round": event.round,
        "tool": event.tool,
        "request": event.request,
        "response": event.response,
        "agent_metadata": dict(event.agent_metadata),
    }


def _reject_forbidden_keys(value: Any, *, depth: int = 0) -> None:
    if depth > 64:
        raise ModelResponseError("Model request nesting exceeds the safety limit")
    if isinstance(value, dict):
        forbidden = set(value).intersection(_FORBIDDEN_REQUEST_KEYS)
        if forbidden:
            raise ModelResponseError(
                "Model request contains forbidden fields: " + ", ".join(sorted(forbidden))
            )
        for item in value.values():
            _reject_forbidden_keys(item, depth=depth + 1)
    elif isinstance(value, list):
        for item in value:
            _reject_forbidden_keys(item, depth=depth + 1)


def _chat_completions_endpoint(base_url: str) -> str:
    normalized = base_url.rstrip("/")
    if normalized.endswith("/chat/completions"):
        return normalized
    return f"{normalized}/chat/completions"


def _post_json(
    url: str,
    headers: Mapping[str, str],
    payload: bytes,
    timeout_seconds: float,
) -> Mapping[str, Any]:
    request = Request(url, data=payload, headers=dict(headers), method="POST")
    try:
        with urlopen(request, timeout=timeout_seconds) as response:  # noqa: S310
            status = response.status
            source = response.read()
    except HTTPError as error:
        detail = error.read(4096).decode("utf-8", errors="replace")
        if error.code in {408, 429} or error.code >= 500:
            raise ModelBackendUnavailableError(
                f"Model endpoint returned retryable HTTP {error.code}: {detail}"
            ) from error
        raise ModelAdapterError(
            f"Model endpoint rejected the request with HTTP {error.code}: {detail}"
        ) from error
    except (TimeoutError, URLError, OSError) as error:
        raise ModelBackendUnavailableError(f"Model endpoint unavailable: {error}") from error
    if not 200 <= status < 300:
        raise ModelBackendUnavailableError(f"Model endpoint returned HTTP {status}")
    try:
        value = json.loads(source)
    except json.JSONDecodeError as error:
        raise ModelResponseError("Model endpoint did not return JSON") from error
    if not isinstance(value, dict):
        raise ModelResponseError("Model endpoint JSON root must be an object")
    return value


def _chat_completion_content(response: Mapping[str, Any]) -> str:
    choices = response.get("choices")
    if not isinstance(choices, list) or not choices or not isinstance(choices[0], Mapping):
        raise ModelResponseError("Model response is missing choices[0]")
    message = choices[0].get("message")
    content = message.get("content") if isinstance(message, Mapping) else None
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        text_parts = [
            item.get("text")
            for item in content
            if isinstance(item, Mapping) and isinstance(item.get("text"), str)
        ]
        if text_parts:
            return "".join(text_parts)
    raise ModelResponseError("Model response message has no text content")
