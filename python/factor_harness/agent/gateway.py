"""Python wrapper for the stateful Rust Agent Tool Gateway."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .. import _native
from ..research import ResearchClient


class AgentGateway:
    """Run-scoped capability gateway; all authorization and persistence stay in Rust."""

    def __init__(self, native: Any, *, capabilities: tuple[str, ...] = ()) -> None:
        self._native = native
        self._capabilities = capabilities

    @classmethod
    def local(
        cls,
        client: ResearchClient,
        run_id: str,
        *,
        policy_config: dict[str, Any],
        screen_plans: list[dict[str, Any]],
        capabilities: list[str],
        memory_path: str | Path | None = None,
        executor_mode: str = "async",
        novelty_plans: list[dict[str, Any]] | None = None,
        model_plans: list[dict[str, Any]] | None = None,
        hft_replay_plans: list[dict[str, Any]] | None = None,
        hft_simulation_plans: list[dict[str, Any]] | None = None,
        information_summary_sources: list[dict[str, Any]] | None = None,
    ) -> AgentGateway:
        """Create a fresh capability session while retaining durable research memory."""

        memory_path = Path(memory_path or client.workspace / "research-memory.sqlite")
        native = _native.AgentToolGateway(
            str(client.database_path),
            str(client.workspace),
            str(memory_path),
            run_id,
            json.dumps(policy_config, separators=(",", ":")),
            json.dumps(screen_plans, separators=(",", ":")),
            json.dumps(capabilities, separators=(",", ":")),
            executor_mode,
            json.dumps(novelty_plans or [], separators=(",", ":")),
            json.dumps(model_plans or [], separators=(",", ":")),
            json.dumps(hft_replay_plans or [], separators=(",", ":")),
            json.dumps(hft_simulation_plans or [], separators=(",", ":")),
            json.dumps(information_summary_sources or [], separators=(",", ":")),
        )
        return cls(native, capabilities=tuple(sorted(set(capabilities))))

    @property
    def capabilities(self) -> tuple[str, ...]:
        """Return the capability subset requested for this Gateway session."""

        return self._capabilities

    def call(self, tool: str, request: dict[str, Any]) -> dict[str, Any] | list[Any]:
        """Call one strict tool and decode its JSON response."""

        source = json.dumps(request, ensure_ascii=False, separators=(",", ":"))
        result = json.loads(self._native.call(tool, source))
        if not isinstance(result, (dict, list)):
            raise TypeError("Agent tool response must be a JSON object or array")
        return result
