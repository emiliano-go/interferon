"""TTL registry (§4.5): tracks expiring signals, emits <type>_expired."""
from __future__ import annotations
import time
from interferon.signals.schema import Signal

class TTLRegistry:
    def __init__(self, clock=time.time): self.clock=clock; self._entries: dict[tuple[str,str|None,str], Signal]={}; self.renewals=0; self.expirations=0
    def track(self, s: Signal) -> bool:
        """True if renewal of an existing entry."""
        if s.ttl is None and s.expires_at is None: return False
        k=(s.container,s.reason,s.type); is_r=k in self._entries
        if is_r: self.renewals+=1
        self._entries[k]=s; return is_r
    def pop_expired(self, now: float|None=None) -> list[Signal]:
        now=self.clock() if now is None else now; out=[]
        for k,s in list(self._entries.items()):
            if s.expires_at is not None and s.expires_at < now:
                del self._entries[k]; self.expirations+=1
                out.append(Signal.create(type=f"{s.type}_expired", container=s.container, priority="info",
                    reason=s.reason, project_signature=s.project_signature, metadata={"expired_for":s.type}))
        return out
    def __len__(self): return len(self._entries)
