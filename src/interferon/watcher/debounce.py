"""Debounce, refractory period, cascade circuit breaker (§4.8/4.9/4.14)."""
from __future__ import annotations
import time
from collections import defaultdict, deque
from interferon.signals.schema import Signal, SignalPriority

class SignalGate:
    """Pure, clock-injectable gate. Returns (allowed, reason) where reason in
    ok|debounced|refractory|cascade. Debounce: non-critical signals become
    pending and are only allowed after they persist debounce_seconds via
    mature(); cancel() when condition clears."""
    def __init__(self, *, debounce_seconds: float=5.0, refractory_seconds: float=10.0,
                 cascade_limit: int=5, cascade_window: float=30.0, clock=time.time):
        self.debounce_seconds=debounce_seconds; self.refractory_seconds=refractory_seconds
        self.cascade_limit=cascade_limit; self.cascade_window=cascade_window; self.clock=clock
        self._pending: dict[tuple[str,str,str|None], float]={}  # key -> first seen
        self._pending_sig: dict[tuple[str,str,str|None], Signal]={}
        self._last_emitted: dict[tuple[str,str,str|None], float]={}
        self._history: dict[str, deque[float]]=defaultdict(deque)
        self._cascade_notified: dict[str,float]={}
        self.metrics: dict[str,int]=defaultdict(int)  # debounced, refractory, cascade_suppressed
    def _key(self,s:Signal): return (s.container,s.type,s.reason)
    def check(self, s: Signal, *, is_renewal: bool=False, bypass_debounce: bool=False) -> tuple[bool,str]:
        now=self.clock(); crit=s.priority==SignalPriority.CRITICAL
        if not crit and not is_renewal and self.refractory_seconds>0:
            k=self._key(s); last=self._last_emitted.get(k)
            if last is not None and now-last < self.refractory_seconds:
                self.metrics["refractory"]+=1; return False,"refractory"
        if crit or is_renewal or bypass_debounce or self.debounce_seconds<=0:
            pass
        else:
            k=self._key(s)
            if k not in self._pending: self._pending[k]=now
            self._pending_sig[k]=s
            if now-self._pending[k] < self.debounce_seconds:
                self.metrics["debounced"]+=1; return False,"debounced"
            del self._pending[k]; self._pending_sig.pop(k,None)
        # cascade (all priorities, except the synthetic suppressed signal itself)
        if s.type!="interferon_cascade_suppressed" and not s.type.endswith("_down"):  # death signal must never be cascade-suppressed (kill+die precursors fill the bucket)
            hist=self._history[s.container]
            while hist and now-hist[0] >= self.cascade_window: hist.popleft()
            if len(hist) >= self.cascade_limit:
                self.metrics["cascade_suppressed"]+=1
                if now-self._cascade_notified.get(s.container,0) >= self.cascade_window:
                    self._cascade_notified[s.container]=now; return False,"cascade_notify"
                return False,"cascade"
        return True,"ok"
    def record_emitted(self, s: Signal) -> None:
        now=self.clock(); self._last_emitted[self._key(s)]=now; self._history[s.container].append(now)
    def cancel(self, container: str, signal_type: str, reason: str|None=None) -> bool:
        k=(container,signal_type,reason); self._pending_sig.pop(k,None)
        return self._pending.pop(k,None) is not None
    def cancel_container(self, container: str) -> int:
        ks=[k for k in self._pending if k[0]==container]
        for k in ks: del self._pending[k]; self._pending_sig.pop(k,None)
        return len(ks)
    def pop_mature(self) -> list[Signal]:
        now=self.clock(); out=[]
        for k,first in list(self._pending.items()):
            if now-first>=self.debounce_seconds:
                del self._pending[k]; s=self._pending_sig.pop(k,None)
                if s is not None: out.append(s)
        return out
    def pending_count(self) -> int: return len(self._pending)
    def pending_by_type(self) -> dict[str,int]:
        out=defaultdict(int)
        for (_,t,_) in self._pending: out[t]+=1
        return dict(out)
    def mature(self, s: Signal) -> bool:
        return s.priority==SignalPriority.CRITICAL or self.debounce_seconds<=0 or (now:=self.clock())-self._pending.get(self._key(s),now) >= self.debounce_seconds
