"""FalkorDB GraphGateway adapter: Cypher builders (pure) + live gateway.

Storage model (one FalkorDB graph):
- ``MemNode{tenant,key,labels_json,props_json}`` — compiler nodes.
- ``MemUser{tenant,user}`` — observation sources.
- ``(MemUser)-[:OBSERVED {kind,target,weight,half_life_days,valid_at}]->(MemNode)``
  — edge observations, identity-keyed by MERGE.
- ``MemForget{tenant,user,kind,target_key,forget_at}`` — forget overlay rows
  (``target_key=""`` = whole kind). Identity-keyed, write-through, exactly
  like the in-memory/ClickHouse adapters: visibility predicates are the
  shared pure functions, so semantics match by construction.

Rebuild deviation (documented): staging is held in adapter memory and
``commit_rebuild`` clears + replays; there is no pointer-swap atomicity or
EXCHANGE TABLES equivalent. Readers during a rebuild still see the
published graph until commit — same staging invisibility as the in-memory
adapter, weaker publish atomicity.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import datetime
from typing import Any, Protocol, cast

from graph_memory.core.lexicon import lexical_hits
from graph_memory.core.types import REFLECTION_KINDS, TenantId, UserKey
from graph_memory.mapping.compiler import EdgeOp, ForgetOp, NodeOp
from graph_memory.projector.gateway import (
    EdgeRow,
    NodeRow,
    observation_is_dead,
    observation_visible_at,
)


class _FalkorGraph(Protocol):
    """The slice of the FalkorDB graph client this adapter uses (DIP seam)."""

    def query(self, query: str, params: dict[str, Any] | None = None) -> Any: ...


# --- Pure Cypher builders (unit-tested offline) ---------------------------


def node_upsert(op: NodeOp) -> tuple[str, dict[str, Any]]:
    query = (
        "MERGE (n:MemNode {tenant: $tenant, key: $key}) "
        "SET n.labels_json = $labels_json, n.props_json = $props_json"
    )
    params = {
        "tenant": str(op.tenant),
        "key": op.key,
        "labels_json": json.dumps(list(op.labels)),
        "props_json": json.dumps(op.props, sort_keys=True),
    }
    return query, params


def edge_upsert(op: EdgeOp) -> list[tuple[str, dict[str, Any]]]:
    query = (
        "MERGE (u:MemUser {tenant: $tenant, user: $user}) "
        "MERGE (n:MemNode {tenant: $tenant, key: $target}) "
        "MERGE (u)-[r:OBSERVED {kind: $kind, target: $target, valid_at: $valid_at}]->(n) "
        "SET r.weight = $weight, r.half_life_days = $half_life_days"
    )
    params = {
        "tenant": str(op.tenant),
        "user": str(op.user),
        "kind": op.kind,
        "target": op.target,
        "weight": op.weight,
        "half_life_days": op.half_life_days,
        "valid_at": op.valid_at.isoformat(),
    }
    return [(query, params)]


def forget_upsert(op: ForgetOp) -> tuple[str, dict[str, Any]]:
    query = (
        "MERGE (f:MemForget {tenant: $tenant, user: $user, kind: $kind, "
        "target_key: $target_key, forget_at: $forget_at})"
    )
    params = {
        "tenant": str(op.tenant),
        "user": str(op.user),
        "kind": op.kind,
        "target_key": op.target or "",
        "forget_at": op.forget_at.isoformat(),
    }
    return query, params


def _parse_dt(value: Any) -> datetime:
    return datetime.fromisoformat(str(value))


class FalkorGraphGateway:  # pragma: no cover - live-tier only (see docstring)
    """GraphGateway over FalkorDB; see module docstring for storage model.

    Coverage: excluded from the offline gate by the pragma above; exercised
    by tests/integration/test_gateway_falkor_live.py when FalkorDB is up.
    """

    def __init__(self, graph: _FalkorGraph) -> None:
        self._graph = graph
        self._staged: list[NodeOp | EdgeOp] | None = None
        self._preserved_edges: list[EdgeOp] = []
        self._preserved_nodes: list[NodeOp] = []

    @classmethod
    def connect(
        cls, host: str = "127.0.0.1", port: int = 6379, graph_name: str = "graph_memory"
    ) -> FalkorGraphGateway:
        try:
            from falkordb import FalkorDB
        except ImportError as exc:
            raise ImportError(
                "FalkorGraphGateway needs the falkordb client: pip install 'graph-memory[falkor]'"
            ) from exc
        db = FalkorDB(host=host, port=port)
        return cls(db.select_graph(graph_name))

    # -- internals ---------------------------------------------------------
    def _q(self, query: str, params: dict[str, Any] | None = None) -> list[list[Any]]:
        result = self._graph.query(query, params)
        return cast("list[list[Any]]", result.result_set)

    def _apply_now(self, ops: Sequence[NodeOp | EdgeOp]) -> None:
        for op in ops:
            match op:
                case NodeOp():
                    q, p = node_upsert(op)
                    self._q(q, p)
                case EdgeOp():
                    for q, p in edge_upsert(op):
                        self._q(q, p)
                case _:
                    raise TypeError(f"unsupported graph op: {type(op).__name__}")

    def _raw_edges(self, tenant: TenantId, user: UserKey) -> list[EdgeRow]:
        rows = self._q(
            "MATCH (u:MemUser {tenant: $tenant, user: $user})-[r:OBSERVED]->(:MemNode) "
            "RETURN r.kind, r.target, r.weight, r.half_life_days, r.valid_at",
            {"tenant": str(tenant), "user": str(user)},
        )
        edges = [
            EdgeRow(
                tenant=tenant,
                user=user,
                kind=str(r[0]),
                target=str(r[1]),
                weight=float(r[2]),
                half_life_days=float(r[3]),
                valid_at=_parse_dt(r[4]),
            )
            for r in rows
        ]
        edges.sort(key=lambda row: (row.kind, row.target, row.valid_at, row.weight))
        return edges

    # -- GraphGateway protocol ----------------------------------------------
    def apply(self, ops: Sequence[NodeOp | EdgeOp]) -> None:
        if self._staged is not None:
            self._staged.extend(ops)
            return
        self._apply_now(ops)

    def apply_forgets(self, forgets: Sequence[ForgetOp]) -> None:
        """Write-through overlay rows (never staged), like every adapter."""
        for op in forgets:
            q, p = forget_upsert(op)
            self._q(q, p)

    def observations(self, tenant: TenantId, user: UserKey) -> list[EdgeRow]:
        directives = self.forget_directives(tenant, user)
        return [r for r in self._raw_edges(tenant, user) if not observation_is_dead(r, directives)]

    def observations_at(self, tenant: TenantId, user: UserKey, as_at: datetime) -> list[EdgeRow]:
        directives = self.forget_directives(tenant, user)
        return [
            r for r in self._raw_edges(tenant, user) if observation_visible_at(r, directives, as_at)
        ]

    def search_edges(
        self, tenant: TenantId, user: UserKey, tokens: Sequence[str]
    ) -> list[tuple[EdgeRow, int]]:
        directives = self.forget_directives(tenant, user)
        return [
            (row, lexical_hits((row.kind, row.target), tokens))
            for row in self._raw_edges(tenant, user)
            if not observation_is_dead(row, directives)
        ]

    def forget_directives(self, tenant: TenantId, user: UserKey) -> list[ForgetOp]:
        rows = self._q(
            "MATCH (f:MemForget {tenant: $tenant, user: $user}) "
            "RETURN f.kind, f.target_key, f.forget_at",
            {"tenant": str(tenant), "user": str(user)},
        )
        ops = [
            ForgetOp(
                tenant=tenant,
                user=user,
                kind=str(r[0]),
                target=str(r[1]) or None,
                forget_at=_parse_dt(r[2]),
            )
            for r in rows
        ]
        ops.sort(key=lambda op: (op.kind, op.target or "", op.forget_at))
        return ops

    def nodes_of(self, tenant: TenantId, keys: Sequence[str]) -> list[NodeRow]:
        if not keys:
            return []
        rows = self._q(
            "MATCH (n:MemNode {tenant: $tenant}) "
            "WHERE n.key IN $keys AND n.labels_json IS NOT NULL "
            "RETURN n.key, n.labels_json, n.props_json",
            {"tenant": str(tenant), "keys": list(keys)},
        )
        return [
            NodeRow(
                tenant=tenant,
                key=str(r[0]),
                labels=tuple(json.loads(str(r[1]))),
                props={str(k): str(v) for k, v in json.loads(str(r[2])).items()},
            )
            for r in rows
        ]

    def users(self, tenant: TenantId) -> list[UserKey]:
        rows = self._q(
            "MATCH (u:MemUser {tenant: $tenant}) RETURN DISTINCT u.user",
            {"tenant": str(tenant)},
        )
        return sorted(UserKey(str(r[0])) for r in rows)

    def clear_kind(self, kind: str) -> None:
        self._q("MATCH ()-[r:OBSERVED {kind: $kind}]->() DELETE r", {"kind": kind})

    def replace_all(self) -> None:
        rows = self._q(
            "MATCH (u:MemUser)-[r:OBSERVED]->(:MemNode) WHERE r.kind IN $kinds "
            "RETURN u.tenant, u.user, r.kind, r.target, r.weight, "
            "r.half_life_days, r.valid_at",
            {"kinds": sorted(REFLECTION_KINDS)},
        )
        self._preserved_edges = [
            EdgeOp(
                tenant=TenantId(str(r[0])),
                user=UserKey(str(r[1])),
                kind=str(r[2]),
                target=str(r[3]),
                weight=float(r[4]),
                half_life_days=float(r[5]),
                valid_at=_parse_dt(r[6]),
            )
            for r in rows
        ]
        pairs = {
            (str(op.tenant), key)
            for op in self._preserved_edges
            for key in (str(op.user), op.target)
        }
        wanted_keys = sorted({key for _, key in pairs})
        nodes: list[NodeOp] = []
        if wanted_keys:
            found = self._q(
                "MATCH (n:MemNode) WHERE n.key IN $keys AND n.labels_json IS NOT NULL "
                "RETURN n.tenant, n.key, n.labels_json, n.props_json",
                {"keys": wanted_keys},
            )
            nodes = [
                NodeOp(
                    tenant=TenantId(str(r[0])),
                    key=str(r[1]),
                    labels=tuple(json.loads(str(r[2]))),
                    props={str(k): str(v) for k, v in json.loads(str(r[3])).items()},
                )
                for r in found
                if (str(r[0]), str(r[1])) in pairs
            ]
        self._preserved_nodes = nodes
        self._staged = []

    def commit_rebuild(self) -> None:
        if self._staged is None:
            return
        staged, self._staged = self._staged, None
        self._q("MATCH (u:MemUser) DETACH DELETE u")
        self._q("MATCH (n:MemNode) DETACH DELETE n")
        self._apply_now([*self._preserved_nodes, *self._preserved_edges, *staged])
        self._preserved_edges = []
        self._preserved_nodes = []
