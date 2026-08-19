"""Provider-neutral Observe → Propose → Execute orchestration loop."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

from .gateway import AgentGateway


class ModelUnavailableError(RuntimeError):
    """The configured model/adapter is temporarily unavailable."""


@dataclass(frozen=True, slots=True)
class AgentAction:
    """One constrained tool call proposed by an Agent adapter."""

    tool: str
    request: dict[str, Any]
    metadata: Mapping[str, Any] = field(default_factory=dict)


class AgentAdapter(Protocol):
    """Minimal model-provider-neutral adapter."""

    def next_action(
        self,
        context: Mapping[str, Any],
        history: Sequence[ResearchEvent],
    ) -> AgentAction: ...


@dataclass(frozen=True, slots=True)
class ResearchEvent:
    """One committed tool interaction visible to the orchestration layer."""

    round: int
    tool: str
    request: dict[str, Any]
    response: dict[str, Any] | list[Any]
    agent_metadata: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ResearchOutcome:
    """Terminal or paused orchestration result."""

    state: str
    rounds: int
    events: tuple[ResearchEvent, ...]
    reason: str


class OfflineScriptedAgent:
    """Deterministic adapter for tests and offline harness conformance runs."""

    def __init__(self, actions: Sequence[AgentAction]) -> None:
        self._actions = tuple(actions)

    def next_action(
        self,
        context: Mapping[str, Any],
        history: Sequence[ResearchEvent],
    ) -> AgentAction:
        checkpoint = context.get("checkpoint")
        completed_before = int(checkpoint["round"]) if isinstance(checkpoint, dict) else 0
        index = max(completed_before, len(history))
        if index >= len(self._actions):
            raise ModelUnavailableError("offline script has no next action")
        return _resolve_action(self._actions[index], history)


class ResearchOrchestrator:
    """Restartable automatic research loop; Rust tools remain the sole fact source."""

    def __init__(
        self,
        gateway: AgentGateway,
        adapter: AgentAdapter,
        run_id: str,
        *,
        max_rounds: int,
        no_improvement_limit: int,
    ) -> None:
        if max_rounds < 1 or no_improvement_limit < 1:
            raise ValueError("round limits must be positive")
        self.gateway = gateway
        self.adapter = adapter
        self.run_id = run_id
        self.max_rounds = max_rounds
        self.no_improvement_limit = no_improvement_limit

    def run(self) -> ResearchOutcome:
        """Run until an explicit finish, budget stop, no-improvement stop, or model pause."""

        context = self._context()
        run = context.get("run")
        if isinstance(run, dict) and run.get("state") == "paused":
            checkpoint = context.get("checkpoint")
            completed = int(checkpoint["round"]) if isinstance(checkpoint, dict) else 0
            self.gateway.call(
                "research.resume",
                {
                    "api_version": "1.0",
                    "run_id": self.run_id,
                    "reason": "Agent adapter available again",
                    "idempotency_key": f"resume-after-{completed}",
                },
            )
            context = self._context()
        checkpoint = context.get("checkpoint")
        start_round = int(checkpoint["round"]) + 1 if isinstance(checkpoint, dict) else 1
        no_improvement = (
            int(checkpoint["no_improvement_rounds"])
            if isinstance(checkpoint, dict)
            else 0
        )
        events: list[ResearchEvent] = []
        for round_number in range(start_round, self.max_rounds + 1):
            try:
                action = self.adapter.next_action(context, events)
                request = dict(action.request)
                request.setdefault("api_version", "1.0")
                request.setdefault("run_id", self.run_id)
                if action.tool == "candidate.decide":
                    request.setdefault("agent_round", round_number)
                    request.setdefault("context_digest", context["context_digest"])
                    request.setdefault("no_improvement_rounds", no_improvement)
                response = self.gateway.call(action.tool, request)
            except ModelUnavailableError as error:
                self._pause(str(error), round_number, context, no_improvement)
                return ResearchOutcome("paused", round_number - 1, tuple(events), str(error))
            except Exception as error:
                if "budget is exhausted" in str(error).lower():
                    return self._finish(
                        "budget_exhausted",
                        str(error),
                        round_number - 1,
                        events,
                    )
                raise
            event = ResearchEvent(
                round_number,
                action.tool,
                request,
                response,
                dict(action.metadata),
            )
            events.append(event)
            if action.tool == "research.finish":
                state = str(response["state"]) if isinstance(response, dict) else "completed"
                return ResearchOutcome(state, round_number, tuple(events), request["reason"])
            if action.tool == "candidate.decide":
                decision_action = request.get("action")
                no_improvement = 0 if decision_action == "request_promotion" else no_improvement + 1
            if action.tool != "candidate.decide":
                self._checkpoint(round_number, context, no_improvement)
            if no_improvement >= self.no_improvement_limit:
                return self._finish(
                    "completed",
                    "no-improvement stop condition reached",
                    round_number,
                    events,
                )
            context = self._context()
        return self._finish("completed", "maximum rounds reached", self.max_rounds, events)

    def _context(self) -> dict[str, Any]:
        response = self.gateway.call(
            "research.get_context",
            {
                "api_version": "1.0",
                "run_id": self.run_id,
                "focus": ["budget", "frontier", "recent_failures", "operator_catalog"],
            },
        )
        if not isinstance(response, dict):
            raise TypeError("research context must be an object")
        return response

    def _checkpoint(
        self,
        round_number: int,
        context: Mapping[str, Any],
        no_improvement: int,
    ) -> None:
        self.gateway.call(
            "research.checkpoint",
            {
                "api_version": "1.0",
                "run_id": self.run_id,
                "round": round_number,
                "context_digest": context["context_digest"],
                "last_decision_id": None,
                "no_improvement_rounds": no_improvement,
                "state": "running",
            },
        )

    def _pause(
        self,
        reason: str,
        round_number: int,
        context: Mapping[str, Any],
        no_improvement: int,
    ) -> None:
        self._checkpoint(round_number - 1, context, no_improvement)
        self.gateway.call(
            "research.pause",
            {
                "api_version": "1.0",
                "run_id": self.run_id,
                "reason": reason,
                "idempotency_key": f"pause-round-{round_number}",
            },
        )

    def _finish(
        self,
        state: str,
        reason: str,
        rounds: int,
        events: Sequence[ResearchEvent],
    ) -> ResearchOutcome:
        self.gateway.call(
            "research.finish",
            {
                "api_version": "1.0",
                "run_id": self.run_id,
                "state": state,
                "reason": reason,
                "idempotency_key": f"finish-{state}-{rounds}",
            },
        )
        return ResearchOutcome(state, rounds, tuple(events), reason)


def _resolve_action(action: AgentAction, history: Sequence[ResearchEvent]) -> AgentAction:
    return AgentAction(
        action.tool,
        _resolve_value(action.request, history),
        dict(action.metadata),
    )


def _resolve_value(value: Any, history: Sequence[ResearchEvent]) -> Any:
    if isinstance(value, str) and value.startswith("$event["):
        return _resolve_reference(value, history)
    if isinstance(value, dict):
        return {key: _resolve_value(item, history) for key, item in value.items()}
    if isinstance(value, list):
        return [_resolve_value(item, history) for item in value]
    return value


def _resolve_reference(reference: str, history: Sequence[ResearchEvent]) -> Any:
    prefix, path = reference.split("].", 1)
    event_index = int(prefix.removeprefix("$event["))
    current: Any = history[event_index].response
    for component in path.split("."):
        name, separator, indices = component.partition("[")
        if name:
            if not isinstance(current, Mapping):
                raise ValueError("placeholder field source is not an object")
            current = current[name]
        while separator:
            index_text, closing, remainder = indices.partition("]")
            if not closing or not isinstance(current, Sequence) or isinstance(current, str):
                raise ValueError("placeholder index source is not a sequence")
            current = current[int(index_text)]
            separator = remainder[:1]
            indices = remainder[1:] if separator == "[" else ""
    return current
