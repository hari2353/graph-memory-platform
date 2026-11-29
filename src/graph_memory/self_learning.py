"""Self-learning ontology (cross-pollinated from Palantir + cognitive architecture).

A knowledge ontology that learns recursively from observations:
observe facts, infer relations from co-occurrence, consolidate duplicates,
and reflect on accumulated knowledge. The ontology grows and refines itself
as more observations arrive, like human learning. Pure Python.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass

from graph_memory.ontology import (
    ENTITY_TYPES,
    Entity,
    OntologyContext,
    Relation,
    build_context,
)


@dataclass
class LearningReport:
    new_facts: int
    new_relations: int
    consolidated: int
    entity_count: int
    relation_count: int
    top_facts: list[tuple[str, int]]


class SelfLearningOntology:
    """Ontology that learns from observations recursively."""

    def __init__(self) -> None:
        self._entities: dict[str, Entity] = {}
        self._relations: list[Relation] = []
        self._fact_counts: Counter[str] = Counter()
        self._relation_set: set[tuple[str, str, str]] = set()

    def observe(self, entity_key: str, entity_type: str, name: str, fact: str) -> None:
        """Record an observation; create entity if needed."""
        if entity_type not in ENTITY_TYPES:
            raise ValueError(f"unknown entity type: {entity_type}")
        if entity_key not in self._entities:
            self._entities[entity_key] = Entity(key=entity_key, type=entity_type, name=name)
        entity = self._entities[entity_key]
        if fact not in entity.facts:
            entity.facts.append(fact)
        self._fact_counts[fact] += 1

    def infer_relations(self) -> int:
        """Infer related_to relations between entities sharing facts.

        Returns count of new relations.
        """
        new_count = 0
        keys = list(self._entities.keys())
        for i, k1 in enumerate(keys):
            for k2 in keys[i + 1 :]:
                shared = set(self._entities[k1].facts) & set(self._entities[k2].facts)
                if shared and (k1, "related_to", k2) not in self._relation_set:
                    self._relations.append(Relation(src=k1, rel="related_to", dst=k2))
                    self._relation_set.add((k1, "related_to", k2))
                    new_count += 1
        return new_count

    def consolidate(self) -> int:
        """Dedup facts per entity. Returns number of facts removed."""
        removed = 0
        for entity in self._entities.values():
            before = len(entity.facts)
            entity.facts = list(dict.fromkeys(entity.facts))
            removed += before - len(entity.facts)
        return removed

    def reflect(self) -> LearningReport:
        """Summarize learned knowledge."""
        new_rels = self.infer_relations()
        consolidated = self.consolidate()
        total_facts = sum(len(e.facts) for e in self._entities.values())
        top = self._fact_counts.most_common(5)
        return LearningReport(
            new_facts=total_facts,
            new_relations=new_rels,
            consolidated=consolidated,
            entity_count=len(self._entities),
            relation_count=len(self._relations),
            top_facts=top,
        )

    def learn(self, observations: list[tuple[str, str, str, str]]) -> LearningReport:
        """Batch learn from observations: (entity_key, type, name, fact).

        Runs observe -> infer -> consolidate -> reflect in one recursive pass.
        """
        for key, etype, name, fact in observations:
            self.observe(key, etype, name, fact)
        return self.reflect()

    def context_for(self, focus: str, depth: int = 1) -> OntologyContext:
        """Build a prompt context from learned knowledge."""
        entities = [
            Entity(key=e.key, type=e.type, name=e.name, facts=list(e.facts))
            for e in self._entities.values()
        ]
        facts = [f for e in self._entities.values() for f in e.facts]
        return build_context(focus, entities, self._relations, facts=facts, depth=depth)
