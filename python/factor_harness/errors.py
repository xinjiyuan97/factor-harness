"""Stable Python exception surface emitted by the Rust core."""

from __future__ import annotations

import json
from typing import Any

from ._native import (
    AuthorizationError,
    BudgetExceededError,
    ConflictError,
    DataQualityError,
    ExecutionError,
    FactorHarnessError,
    InternalError,
    NotFoundError,
    StorageError,
    ValidationError,
)


def error_details(error: FactorHarnessError) -> dict[str, Any]:
    """Decode the permission-filtered details attached to a native exception."""

    value = json.loads(str(error.details_json))
    if not isinstance(value, dict):
        raise TypeError("Factor Harness error details must be a JSON object")
    return value


__all__ = [
    "AuthorizationError",
    "BudgetExceededError",
    "ConflictError",
    "DataQualityError",
    "ExecutionError",
    "FactorHarnessError",
    "InternalError",
    "NotFoundError",
    "StorageError",
    "ValidationError",
    "error_details",
]
