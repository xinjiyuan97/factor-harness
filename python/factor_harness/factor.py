"""Declarative FactorSpec builder for researchers and Agent orchestrators.

The builder only creates constrained JSON. Parsing, type/unit checks, leakage rules,
history inference, and execution-plan identity remain owned by the Rust compiler.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from . import _native


@dataclass(frozen=True, slots=True)
class Expr:
    """Opaque reference to a node owned by one builder."""

    node_id: str
    _owner: int


@dataclass(frozen=True, slots=True)
class Input:
    """Declared dataset input that can produce field expressions."""

    alias: str
    dataset_ref: str
    fields: tuple[str, ...]
    _builder: FactorBuilder

    def field(self, name: str) -> Expr:
        """Create an input node for one predeclared field."""

        if name not in self.fields:
            raise ValueError(f"field {name!r} was not declared for input {self.alias!r}")
        return self._builder.op("input@1", source=self.alias, field=name)


class FactorBuilder:
    """Small, deterministic builder for FactorSpec v1.

    It intentionally has no callback or arbitrary-code escape hatch, so an Agent can only
    compose versioned operators and declared dataset fields.
    """

    def __init__(
        self,
        name: str,
        namespace: str,
        *,
        clock: dict[str, Any],
        universe_ref: str | None = None,
        description: str | None = None,
    ) -> None:
        self.name = name
        self.namespace = namespace
        self.clock = dict(clock)
        self.universe_ref = universe_ref
        self.description = description
        self._inputs: list[dict[str, Any]] = []
        self._parameters: dict[str, dict[str, Any]] = {}
        self._nodes: list[dict[str, Any]] = []
        self._owner = id(self)

    def input(self, alias: str, dataset_ref: str, fields: list[str]) -> Input:
        """Declare a versioned dataset input."""

        if any(item["alias"] == alias for item in self._inputs):
            raise ValueError(f"duplicate input alias {alias!r}")
        unique_fields = tuple(dict.fromkeys(fields))
        if not unique_fields:
            raise ValueError("input fields cannot be empty")
        self._inputs.append(
            {"alias": alias, "dataset_ref": dataset_ref, "fields": list(unique_fields)}
        )
        return Input(alias, dataset_ref, unique_fields, self)

    def parameter(self, name: str, parameter_type: str, value: Any) -> str:
        """Declare a typed parameter and return its DSL reference."""

        if name in self._parameters:
            raise ValueError(f"duplicate parameter {name!r}")
        self._parameters[name] = {"type": parameter_type, "value": value}
        return f"${name}"

    def op(self, operator: str, *inputs: Expr, node_id: str | None = None, **args: Any) -> Expr:
        """Append a version-bound operator node."""

        for expression in inputs:
            if expression._owner != self._owner:
                raise ValueError("cannot combine expressions from different builders")
        node_id = node_id or f"n{len(self._nodes) + 1}"
        if any(node["id"] == node_id for node in self._nodes):
            raise ValueError(f"duplicate node ID {node_id!r}")
        node: dict[str, Any] = {"id": node_id, "op": operator}
        if inputs:
            node["inputs"] = [expression.node_id for expression in inputs]
        if args:
            node["args"] = args
        self._nodes.append(node)
        return Expr(node_id=node_id, _owner=self._owner)

    def build(
        self,
        root: Expr,
        *,
        output_name: str = "value",
        dtype: str = "float64",
        unit: str = "dimensionless",
        domain: str = "per_instrument",
        decision_delay: str = "0ns",
        late_data_policy: str = "reject",
        null_policy: str = "propagate",
        warmup: dict[str, Any] | None = None,
        resource_limits: dict[str, Any] | None = None,
        tags: list[str] | None = None,
    ) -> dict[str, Any]:
        """Build FactorSpec JSON without executing or trusting Python semantics."""

        if root._owner != self._owner:
            raise ValueError("root expression belongs to a different builder")
        spec: dict[str, Any] = {
            "schema_version": "1.0",
            "name": self.name,
            "namespace": self.namespace,
            "clock": self.clock,
            "inputs": self._inputs,
            "parameters": self._parameters,
            "expression": {"root": root.node_id, "nodes": self._nodes},
            "availability": {
                "decision_delay": decision_delay,
                "late_data_policy": late_data_policy,
            },
            "null_policy": null_policy,
            "output": {
                "name": output_name,
                "dtype": dtype,
                "unit": unit,
                "domain": domain,
            },
        }
        optional = {
            "universe_ref": self.universe_ref,
            "description": self.description,
            "warmup": warmup,
            "resource_limits": resource_limits,
            "tags": tags,
        }
        spec.update({key: value for key, value in optional.items() if value is not None})
        return spec


def compile_factor(spec: dict[str, Any]) -> dict[str, Any]:
    """Compile a FactorSpec with the Rust compiler and return its immutable plan."""

    source = json.dumps(spec, ensure_ascii=False, separators=(",", ":"))
    plan = json.loads(_native.compile_factor_spec(source))
    assert isinstance(plan, dict)
    return plan
