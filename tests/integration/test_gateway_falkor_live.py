"""FalkorDB gateway parity: same ops through InMemory and FalkorDB gateways
must answer identically. Marker `falkor` (not `live`): tests/conftest gates
the whole live tier on ClickHouse reachability, which is unrelated here.
Skipped when no FalkorDB server answers at FALKORDB_HOST:FALKORDB_PORT.
"""

from __future__ import annotations

import contextlib
import os
import socket
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

import pytest

from graph_memory.core.types import TenantId, UserKey
from graph_memory.mapping.compiler import EdgeOp, ForgetOp, NodeOp
from graph_memory.projector.gateway import InMemoryGraphGateway
from graph_memory.projector.gateway_falkor import FalkorGraphGateway

pytestmark = pytest.mark.falkor
_T = TenantId("acme")
_T0 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


def _edge(user: str, kind: str, target: str, at: datetime, weight: float = 1.0) -> EdgeOp:
    return EdgeOp(
        tenant=_T,
        user=UserKey(user),
        kind=kind,
        target=target,
        weight=weight,
        half_life_days=365.0,
        valid_at=at,
    )


_Pair = tuple[FalkorGraphGateway, InMemoryGraphGateway]


@pytest.fixture()
def pair() -> Iterator[_Pair]:
    falkordb = pytest.importorskip("falkordb")
    host = os.environ.get("FALKORDB_HOST", "127.0.0.1")
    port = int(os.environ.get("FALKORDB_PORT", "6379"))
    try:
        with socket.create_connection((host, port), timeout=0.5):
            pass
    except OSError:
        pytest.skip(f"no FalkorDB at {host}:{port}")
    db = falkordb.FalkorDB(host=host, port=port)
    graph = db.select_graph(f"test_{uuid.uuid4().hex[:12]}")
    gateway = FalkorGraphGateway(graph)
    try:
        yield gateway, InMemoryGraphGateway()
    finally:
        with contextlib.suppress(Exception):
            graph.delete()


def test_apply_and_read_parity(pair: _Pair) -> None:
    fk, mem = pair
    ops: list[NodeOp | EdgeOp] = [
        NodeOp(tenant=_T, key="python", labels=("Skill",), props={"level": "3"}),
        NodeOp(tenant=_T, key="go", labels=("Skill",), props={}),
        _edge("u1", "HAS_SKILL", "python", _T0, 0.5),
        _edge("u1", "HAS_SKILL", "go", _T0),
        _edge("u2", "HAS_SKILL", "python", _T0),
    ]
    for gw in (fk, mem):
        gw.apply(ops)
    assert fk.observations(_T, UserKey("u1")) == mem.observations(_T, UserKey("u1"))
    assert fk.users(_T) == mem.users(_T)
    assert fk.nodes_of(_T, ["python", "go", "missing"]) == mem.nodes_of(
        _T, ["python", "go", "missing"]
    )


def test_forget_and_point_in_time_parity(pair: _Pair) -> None:
    fk, mem = pair
    forget_at = _T0 + timedelta(days=1)
    for gw in (fk, mem):
        gw.apply([_edge("u1", "HAS_SKILL", "python", _T0)])
        gw.apply_forgets(
            [
                ForgetOp(
                    tenant=_T,
                    user=UserKey("u1"),
                    kind="HAS_SKILL",
                    target=None,
                    forget_at=forget_at,
                )
            ]
        )
    assert fk.observations(_T, UserKey("u1")) == mem.observations(_T, UserKey("u1")) == []
    before = _T0 + timedelta(hours=1)
    assert fk.observations_at(_T, UserKey("u1"), before) == mem.observations_at(
        _T, UserKey("u1"), before
    )
    assert len(fk.observations_at(_T, UserKey("u1"), before)) == 1
    assert fk.forget_directives(_T, UserKey("u1")) == mem.forget_directives(_T, UserKey("u1"))


def test_search_edges_parity(pair: _Pair) -> None:
    fk, mem = pair
    ops = [_edge("u1", "HAS_SKILL", "python", _T0), _edge("u1", "LIKES", "green tea", _T0)]
    for gw in (fk, mem):
        gw.apply(ops)
    tokens = ("pyth", "tea")
    assert fk.search_edges(_T, UserKey("u1"), tokens) == mem.search_edges(_T, UserKey("u1"), tokens)


def test_rebuild_staging_invisible_until_commit(pair: _Pair) -> None:
    fk, mem = pair
    refl = _edge("u1", "SIMILAR_TO", "python", _T0)
    for gw in (fk, mem):
        gw.apply([_edge("u1", "HAS_SKILL", "python", _T0), refl])
        gw.replace_all()
        gw.apply([_edge("u1", "HAS_SKILL", "go", _T0)])
    assert fk.observations(_T, UserKey("u1")) == mem.observations(_T, UserKey("u1"))
    assert {r.target for r in fk.observations(_T, UserKey("u1"))} == {"python"}
    for gw in (fk, mem):
        gw.commit_rebuild()
    # reflection edge preserved, pre-rebuild HAS_SKILL replaced by staged go
    assert fk.observations(_T, UserKey("u1")) == mem.observations(_T, UserKey("u1"))
    assert {(r.kind, r.target) for r in fk.observations(_T, UserKey("u1"))} == {
        ("SIMILAR_TO", "python"),
        ("HAS_SKILL", "go"),
    }


def test_clear_kind_parity(pair: _Pair) -> None:
    fk, mem = pair
    ops = [_edge("u1", "HAS_SKILL", "python", _T0), _edge("u1", "LIKES", "tea", _T0)]
    for gw in (fk, mem):
        gw.apply(ops)
        gw.clear_kind("HAS_SKILL")
    assert fk.observations(_T, UserKey("u1")) == mem.observations(_T, UserKey("u1"))
    assert [r.target for r in fk.observations(_T, UserKey("u1"))] == ["tea"]
