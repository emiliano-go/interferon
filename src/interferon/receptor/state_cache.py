"""In-memory last-known-state cache for receptors (§7.7)."""
from typing import Any
class StateCache:
    def __init__(self): self._states: dict[str,dict[str,Any]]={}
    def update(self, container: str, state: dict[str,Any]) -> None: self._states[container]=dict(state)
    def record_signal(self, sig) -> None:
        cur=self._states.get(sig.container,{})
        t=sig.type; st=("DOWN" if t.endswith("_down") else "DEGRADED" if t.endswith(("_degraded","_overloaded","_slow")) or "degraded" in t else "RECOVERING" if t.endswith("_recovering") else "HEALTHY" if t.endswith(("_healthy","_expired")) else "STOPPED" if t.endswith("_stopped") else cur.get("state"))
        self._states[sig.container]={**cur,"state":st,"since":sig.timestamp,"last_signal":sig.type,"reason":sig.reason}
    def prime(self, containers: dict[str,dict]) -> None:
        for name,d in containers.items(): self._states[name]=dict(d)
    def apply_failure_mode(self, mode: str) -> None:
        for name,d in self._states.items():
            if mode=="healthy": d["state"]="HEALTHY"
            elif mode=="degraded": d["state"]="DEGRADED"
            # freeze: no-op (§7.6)
    def get(self, container: str): return dict(self._states[container]) if container in self._states else None
    def all(self): return {k:dict(v) for k,v in self._states.items()}
    def clear(self): self._states.clear()
