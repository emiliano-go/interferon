"""Origin-aware startup reconciliation (§5.3)."""
from __future__ import annotations
import time
from typing import Any, Protocol
from interferon.log import get_logger
logger=get_logger(__name__)
class DockerLike(Protocol):
    async def list_containers(self, all: bool=True) -> list[dict]: ...
    async def recent_events(self, since: float, until: float) -> list[dict]: ...

def classify_container_state(c: dict[str,Any]) -> str:
    st=((c.get("State") or {}).get("Status") or c.get("state") or "").lower()
    if st=="running":
        health=(((c.get("State") or {}).get("Health") or {}).get("Status","")).lower()
        return "DEGRADED" if health=="unhealthy" else "HEALTHY"
    if st in ("exited","dead"): return "DOWN"
    if st in ("paused","restarting","removing"): return "DEGRADED"
    if st=="created": return "UNKNOWN"
    return "UNKNOWN"

async def reconcile(app, docker: DockerLike|None, reconcile_window: float=300.0, *, inspect_only: bool=False) -> None:
    """Phase0 already seeded by app.load_store(). Phase1 inspect overwrites
    lifecycle rows only. Phase2 replay bypasses debounce/refractory."""
    if docker is None: return
    try: containers=await docker.list_containers(all=True)
    except Exception: logger.exception("reconcile: inspect failed"); containers=[]
    for c in containers:
        cid=c.get("Id") or c.get("id") or ""
        labels=((c.get("Config") or {}).get("Labels") or c.get("labels") or {})
        _n=c.get("Name") or (c.get("Names",[None])[0] if isinstance(c.get("Names"),list) and c.get("Names") else None) or c.get("name")
        name=str(_n or cid[:12]).lstrip("/")
        app.apply_lifecycle_state(cid, name, classify_container_state(c), labels)
    if inspect_only: return
    try:
        now=time.time(); events=await docker.recent_events(now-reconcile_window, now)
    except Exception: logger.exception("reconcile: event replay failed"); events=[]
    for ev in events or []:
        try: await app.process_event(ev, replay=True)
        except Exception: logger.exception("reconcile: event failed")
    await app.reemit_nonhealthy()
