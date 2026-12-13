"""Sync SDK receptor (§7.3): threading + http.client, zero deps."""
from __future__ import annotations
import fnmatch, http.client, json, threading, time
from collections.abc import Callable
from dataclasses import dataclass
from interferon.log import get_logger
from interferon.receptor.state_cache import StateCache
from interferon.receptor.receptor import _ROLE_PREFIX
from interferon.signals.schema import Signal
logger=get_logger(__name__)
SignalHandler=Callable[[Signal], None]
@dataclass(frozen=True, slots=True)
class SyncHandlerRegistration:
    pattern: str; handler: SignalHandler; reason: str|None=None; priority: str|None=None

class SyncReceptor:
    def __init__(self, *, host: str="interferon", port: int=8765, transport: str="sse", project_id: str|None=None,
                 auth_token: str|None=None, failure_mode: str="freeze", prime_on_connect: bool=True,
                 discard_expired: bool=True, heartbeat_interval: float=5.0):
        if transport!="sse": raise ValueError("SyncReceptor currently supports sse only; use Receptor for redis/socket")
        self.host=host; self.port=port; self.transport=transport; self.project_id=project_id; self.auth_token=auth_token
        self.failure_mode=failure_mode; self.prime_on_connect=prime_on_connect; self.discard_expired=discard_expired
        self.heartbeat_interval=heartbeat_interval; self.cache=StateCache(); self.handlers=[]; self._silent=[]
        self.last_heartbeat=None; self.silent=False; self._stopped=threading.Event(); self._thread=None
    def on(self, pattern: str="*", *, reason: str|None=None, priority: str|None=None, role: str|None=None):
        if role is not None: pattern=f"{_ROLE_PREFIX.get(role,role)}_*"
        def deco(h): self.handlers.append(SyncHandlerRegistration(pattern,h,reason,priority.lower() if priority else None)); return h
        return deco
    def on_watcher_silent(self, fn): self._silent.append(fn); return fn
    def _headers(self): return {"Authorization":f"Bearer {self.auth_token}"} if self.auth_token else {}
    def dispatch(self, sig):
        if self.discard_expired and sig.is_expired(): return 0
        self.cache.record_signal(sig); n=0
        for reg in list(self.handlers):
            if fnmatch.fnmatch(sig.type,reg.pattern) and (not reg.reason or sig.reason==reg.reason) and (not reg.priority or sig.priority.value==reg.priority):
                try: reg.handler(sig); n+=1
                except Exception: logger.exception("handler failed")
        return n
    def fetch_state(self):
        c=http.client.HTTPConnection(self.host,self.port,timeout=10); c.request("GET","/state",headers=self._headers())
        r=c.getresponse(); data=json.loads(r.read().decode()); c.close()
        if r.status!=200: raise ConnectionError(f"/state {r.status}")
        self.cache.prime(data.get("containers",{})); return data.get("containers",{})
    def emit(self, signal_type: str, **kw):
        sig=Signal.create(type=signal_type,container=kw.pop("container","__programmatic__"),project_signature=self.project_id,**kw)
        c=http.client.HTTPConnection(self.host,self.port,timeout=10); body=json.dumps(sig.to_dict()).encode()
        c.request("POST","/emit",body=body,headers={**self._headers(),"Content-Type":"application/json"}); r=c.getresponse(); r.read(); c.close(); return sig
    def _handle_silence(self):
        if not self.silent:
            self.silent=True; self.cache.apply_failure_mode(self.failure_mode)
            for h in self._silent:
                try: h()
                except Exception: logger.exception("silent handler failed")
    def _loop(self):
        delay=1.0
        if self.prime_on_connect:
            try: self.fetch_state()
            except Exception: logger.warning("priming failed", exc_info=True)
        self.last_heartbeat=time.time()
        while not self._stopped.is_set():
            try:
                q=f"/signals?project_id={self.project_id}" if self.project_id else "/signals"
                c=http.client.HTTPConnection(self.host,self.port,timeout=max(self.heartbeat_interval*3,3))
                c.request("GET",q,headers={**self._headers(),"Accept":"text/event-stream"}); resp=c.getresponse()
                if resp.status!=200: raise ConnectionError(f"/signals {resp.status}")
                buf=b""
                while not self._stopped.is_set():
                    chunk=resp.read1(65536) if hasattr(resp,"read1") else resp.read(65536)
                    if not chunk: break
                    buf+=chunk
                    while b"\n\n" in buf:
                        frame,buf=buf.split(b"\n\n",1)
                        for ln in frame.decode(errors="replace").splitlines():
                            if ln.startswith("data:"):
                                try: sig=Signal.from_dict(json.loads(ln[5:].strip()))
                                except Exception: logger.warning('discarding malformed signal frame', exc_info=True); continue
                                if sig.type=="heartbeat":
                                    self.last_heartbeat=time.time()
                                    if self.silent:
                                        self.silent=False
                                        if self.prime_on_connect:
                                            try: self.fetch_state()
                                            except Exception: logger.warning('re-prime after silence failed', exc_info=True)
                                else: self.dispatch(sig)
                    if self.last_heartbeat and time.time()-self.last_heartbeat>self.heartbeat_interval*2: self._handle_silence()
                c.close(); delay=1.0
            except Exception:
                logger.warning('sync stream dropped; reconnecting', exc_info=True)
                if self._stopped.is_set(): break
                self._handle_silence(); self._stopped.wait(delay); delay=min(delay*2,30)
    def start(self) -> None:
        """Blocking by default; use start_background() for threaded."""
        self._stopped.clear(); self._loop()
    def start_background(self):
        def _guarded():
            try: self._loop()
            except Exception: logger.critical('sync receptor thread died', exc_info=True)
        self._thread=threading.Thread(target=_guarded,daemon=True); self._thread.start(); return self._thread
    def stop(self): self._stopped.set()
    def state(self, container: str): return self.cache.get(container)
    def all_states(self): return self.cache.all()
