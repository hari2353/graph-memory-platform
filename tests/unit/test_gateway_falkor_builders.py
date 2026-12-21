"""Offline unit tests for the FalkorDB Cypher builders (no server needed)."""

from __future__ import annotations

import json
from datetime import UTC, datetime

from graph_memory.core.types import TenantId, UserKey
from graph_memory.mapping.compiler import EdgeOp, ForgetOp, NodeOp
from graph_memory.projector.gateway_falkor import (
    edge_upsert,
    forget_upsert,
    node_upsert,
)

_T = TenantId("acme")
_AT = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


def test_node_upsert_merges_by_tenant_and_key() -> None:
    op = NodeOp(tenant=_T, key="python", labels=("Skill", "Topic"), props={"level": "3"})
    query, params = node_upsert(op)
    assert "MERGE" in query and "MemNode" in query
    assert params["tenant"] == "acme"
    assert params["key"] == "python"
    assert json.loads(params["labels_json"]) == ["Skill", "Topic"]
    assert json.loads(params["props_json"]) == {"level": "3"}


def test_edge_upsert_carries_observation_identity() -> None:
    op = EdgeOp(
        tenant=_T,
        user=UserKey("u1"),
        kind="HAS_SKILL",
        target="python",
        weight=0.5,
        half_life_days=90.0,
        valid_at=_AT,
    )
    statements = edge_upsert(op)
    assert len(statements) == 1
    query, params = statements[0]
    assert "OBSERVED" in query and "MERGE" in query
    assert params["user"] == "u1"
    assert params["kind"] == "HAS_SKILL"
    assert params["target"] == "python"
    assert params["weight"] == 0.5
    assert params["valid_at"] == _AT.isoformat()


def test_forget_upsert_whole_kind_uses_empty_target_sentinel() -> None:
    op = ForgetOp(tenant=_T, user=UserKey("u1"), kind="HAS_SKILL", target=None, forget_at=_AT)
    query, params = forget_upsert(op)
    assert "MemForget" in query
    assert params["target_key"] == ""
    assert params["forget_at"] == _AT.isoformat()
