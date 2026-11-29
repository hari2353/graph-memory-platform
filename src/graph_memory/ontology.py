"""Ontology-based prompt context (cross-pollinated from graph/KG practice).

A small, typed ontology (entity types + relation types) plus a context
assembler that walks the graph to build a structured prompt context, so an
agent's prompt carries entities, relations and recent facts instead of a
flat episode dump. Pure Python, no LLM dependency.
"""

from __future__ import annotations

from dataclasses import dataclass, field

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
    if focus and not any(e.key == focus for e in entities):
        # focus may be a free-form label; still build context
        pass
    ctx_entities = list(entities)
    ctx_relations = list(relations)
    if depth == 1:
        neighbor_keys = {r.dst for r in relations if r.src == focus} | {
            r.src for r in relations if r.dst == focus
        }
        neighbor_keys.add(focus)
        ctx_entities = [e for e in entities if e.key in neighbor_keys or e.key == focus]
        ctx_relations = [r for r in relations if r.src in neighbor_keys or r.dst in neighbor_keys]
    return OntologyContext(
        focus=focus, entities=ctx_entities, relations=ctx_relations, facts=list(facts or [])
    )
