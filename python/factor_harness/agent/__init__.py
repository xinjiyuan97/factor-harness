"""Trusted automatic-research orchestration interfaces."""

from .gateway import AgentGateway
from .model_adapter import (
    AgentToolCatalog,
    CallableModelBackend,
    ModelAdapterError,
    ModelBackend,
    ModelBackendUnavailableError,
    ModelRequest,
    ModelResponseError,
    ModelResult,
    OpenAICompatibleBackend,
    StructuredModelAdapter,
)
from .orchestrator import (
    AgentAction,
    AgentAdapter,
    ModelUnavailableError,
    OfflineScriptedAgent,
    ResearchEvent,
    ResearchOrchestrator,
    ResearchOutcome,
)
from .skills import (
    SkillConflictError,
    SkillManifest,
    SkillRegistry,
    SkillRegistryError,
    SkillSnapshot,
    SkillValidationError,
)

__all__ = [
    "AgentAction",
    "AgentAdapter",
    "AgentGateway",
    "AgentToolCatalog",
    "CallableModelBackend",
    "ModelAdapterError",
    "ModelBackend",
    "ModelBackendUnavailableError",
    "ModelRequest",
    "ModelResponseError",
    "ModelResult",
    "ModelUnavailableError",
    "OpenAICompatibleBackend",
    "OfflineScriptedAgent",
    "ResearchEvent",
    "ResearchOrchestrator",
    "ResearchOutcome",
    "SkillConflictError",
    "SkillManifest",
    "SkillRegistry",
    "SkillRegistryError",
    "SkillSnapshot",
    "SkillValidationError",
    "StructuredModelAdapter",
]
