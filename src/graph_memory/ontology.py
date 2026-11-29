"""Ontology layer (cross-pollinated from KG practice + Palantir Foundry/AIP).

Two complementary pieces:

1. A lightweight knowledge-graph ontology (entity/relation types + a
   context assembler) for building structured prompt context.
2. A Palantir-style operational ontology: typed objects, interfaces for
   polymorphism, governed actions with validation + writeback, and an
   audit trail. Pure Python, no external dependency.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

# ---------------------------------------------------------------------------
# Knowledge-graph ontology (prompt context)
# ---------------------------------------------------------------------------

ENTITY_TYPES = ("person", "project", "concept", "tool", "document")
RELATION_TYPES = ("uses", "owns", "depends_on", "related_to", "part_of")


@dataclass
class Entity:
    key: str
    type: str
    name: str
    facts: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        if self.type not in ENTITY_TYPES:
            raise ValueError(f"unknown entity type: {self.type}")
        if not self.key.strip() or not self.name.strip():
            raise ValueError("key and name must be non-empty")


@dataclass
class Relation:
    src: str
    rel: str
    dst: str

    def __post_init__(self) -> None:
        if self.rel not in RELATION_TYPES:
            raise ValueError(f"unknown relation type: {self.rel}")


@dataclass
class OntologyContext:
    focus: str
    entities: list[Entity] = field(default_factory=list)
    relations: list[Relation] = field(default_factory=list)
    facts: list[str] = field(default_factory=list)

    def to_prompt(self) -> str:
        lines = [f"# Context for {self.focus}", "", "## Entities"]
        for e in self.entities:
            lines.append(f"- {e.name} ({e.type}): {', '.join(e.facts) if e.facts else 'no facts'}")
        lines.append("")
        lines.append("## Relations")
        for r in self.relations:
            lines.append(f"- {r.src} --{r.rel}--> {r.dst}")
        if self.facts:
            lines.append("")
            lines.append("## Recent facts")
            for f in self.facts:
                lines.append(f"- {f}")
        return "\n".join(lines)


def build_context(
    focus: str,
    entities: list[Entity],
    relations: list[Relation],
    facts: list[str] | None = None,
    depth: int = 1,
) -> OntologyContext:
    """Assemble a prompt context, optionally filtering to depth-1 neighbors."""
    if depth < 1:
        raise ValueError("depth must be >= 1")
    ctx_entities = list(entities)
    ctx_relations = list(relations)
    if depth == 1:
        neighbor_keys = {r.dst for r in relations if r.src == focus} | {
            r.src for r in relations if r.dst == focus
        }
        neighbor_keys.add(focus)
        ctx_entities = [e for e in entities if e.key in neighbor_keys]
        ctx_relations = [r for r in relations if r.src in neighbor_keys or r.dst in neighbor_keys]
    return OntologyContext(
        focus=focus, entities=ctx_entities, relations=ctx_relations, facts=list(facts or [])
    )


# ---------------------------------------------------------------------------
# Palantir-style operational ontology
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ObjectTypeDef:
    """A typed object (the 'noun')."""

    name: str
    properties: tuple[str, ...] = ()
    interfaces: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("name must be non-empty")
        if len(self.properties) != len(set(self.properties)):
            raise ValueError("duplicate property names")
        if len(self.interfaces) != len(set(self.interfaces)):
            raise ValueError("duplicate interface names")


@dataclass(frozen=True, slots=True)
class InterfaceDef:
    """Shared shape/capability (polymorphism)."""

    name: str
    properties: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("name must be non-empty")


@dataclass
class Action:
    """A governed operation (the 'verb')."""

    name: str
    object_type: str
    validate: Callable[[dict[str, Any]], list[str]] | None = None
    execute: Callable[[dict[str, Any]], dict[str, Any]] | None = None
    audit: bool = True

    def run(self, params: dict[str, Any]) -> dict[str, Any]:
        errors: list[str] = []
        if self.validate is not None:
            errors = list(self.validate(params))
        if errors:
            raise ValueError("validation failed: " + "; ".join(errors))
        result: dict[str, Any] = {}
        if self.execute is not None:
            result = self.execute(params)
        return result


@dataclass(frozen=True, slots=True)
class AuditEntry:
    timestamp: str
    action: str
    object_type: str
    params: dict[str, Any]
    result: dict[str, Any]
    actor: str = "system"


class Ontology:
    """Registry of object types, interfaces, actions + audit log."""

    def __init__(self) -> None:
        self._objects: dict[str, ObjectTypeDef] = {}
        self._interfaces: dict[str, InterfaceDef] = {}
        self._actions: dict[str, Action] = {}
        self._audit: list[AuditEntry] = []

    def register_object(self, obj: ObjectTypeDef) -> None:
        if obj.name in self._objects:
            raise ValueError(f"object type already registered: {obj.name}")
        self._objects[obj.name] = obj

    def register_interface(self, iface: InterfaceDef) -> None:
        if iface.name in self._interfaces:
            raise ValueError(f"interface already registered: {iface.name}")
        self._interfaces[iface.name] = iface

    def register_action(self, action: Action) -> None:
        if action.name in self._actions:
            raise ValueError(f"action already registered: {action.name}")
        if action.object_type not in self._objects:
            raise ValueError(f"unknown object type: {action.object_type}")
        self._actions[action.name] = action

    def get_object(self, name: str) -> ObjectTypeDef | None:
        return self._objects.get(name)

    def get_action(self, name: str) -> Action | None:
        return self._actions.get(name)

    def invoke(
        self, action_name: str, params: dict[str, Any], *, actor: str = "system"
    ) -> dict[str, Any]:
        action = self._actions.get(action_name)
        if action is None:
            raise ValueError(f"unknown action: {action_name}")
        result = action.run(params)
        if action.audit:
            self._audit.append(
                AuditEntry(
                    timestamp=datetime.now(UTC).isoformat(timespec="seconds"),
                    action=action_name,
                    object_type=action.object_type,
                    params=dict(params),
                    result=dict(result),
                    actor=actor,
                )
            )
        return result

    def audit_log(self) -> list[AuditEntry]:
        return list(self._audit)

    def implements(self, object_type: str, interface: str) -> bool:
        obj = self._objects.get(object_type)
        if obj is None:
            return False
        return interface in obj.interfaces

    def objects_implementing(self, interface: str) -> list[str]:
        return [name for name, obj in self._objects.items() if interface in obj.interfaces]
