"""Async SDK receptor (§7.2-7.11). Zero-dep SSE default."""
from __future__ import annotations
import asyncio, fnmatch, json, time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from interferon.log import get_logger
from interferon.receptor.state_cache import StateCache
from interferon.signals.schema import Signal
from interferon.transports.sse import connect_sse
logger=get_logger(__name__)
SignalHandler=Callable[[Signal], Awaitable[None]]

@dataclass(frozen=True, slots=True)
class HandlerRegistration:
    pattern: str; handler: SignalHandler; reason: str|None=None; priority: str|None=None; role: str|None=None

_ROLE_PREFIX={"database":"db","api":"api","worker":"worker","cache":"cache","frontend":"frontend"}

class WatcherSilentError(RuntimeError): pass

class Receptor:
    def __init__(self, *, host: str="interferon", port: int=8765, transport: str="sse", project_id: str|None=None,
                 auth_token: str|None=None, failure_mode: str="freeze", prime_on_connect: bool=True,
                 discard_expired: bool=True, redis_url: str|None=None, socket_path: str|None=None,
                 heartbeat_interval: float=5.0, base_url: str|None=None):
        if transport not in ("sse","redis","socket"): raise ValueError(f"unknown transport {transport!r}")
        if transport=="redis" and not redis_url: raise ValueError("redis_url required for redis transport")
        if transport=="socket" and not socket_path: raise ValueError("socket_path required for socket transport")
        if failure_mode not in ("freeze","healthy","degraded"): raise ValueError("failure_mode must be freeze|healthy|degraded")
        self.host=host; self.port=port; self.transport=transport; self.project_id=project_id; self.auth_token=auth_token
        self.failure_mode=failure_mode; self.prime_on_connect=prime_on_connect; self.discard_expired=discard_expired
        self.redis_url=redis_url; self.socket_path=socket_path; self.heartbeat_interval=heartbeat_interval; self.base_url=base_url
        self.cache=StateCache(); self.handlers: list[HandlerRegistration]=[]; self._silent_handlers=[]
        self.last_heartbeat: float|None=None; self._stopped=False; self.silent=False; self._primed=False
    def on(self, pattern: str="*", *, reason: str|None=None, priority: str|None=None, role: str|None=None):
        if role is not None: pattern=f"{_ROLE_PREFIX.get(role,role)}_*"
        def deco(h): self.handlers.append(HandlerRegistration(pattern,h,reason,priority.lower() if priority else None,role)); return h
        return deco
    def on_watcher_silent(self, fn): self._silent_handlers.append(fn); return fn
    def _matches(self, reg, sig):
        if not fnmatch.fnmatch(sig.type, reg.pattern): return False
        if reg.reason and sig.reason!=reg.reason: return False
        if reg.priority and sig.priority.value!=reg.priority: return False
        return True
    async def dispatch(self, sig: Signal) -> int:
        if self.discard_expired and sig.is_expired(): return 0
        self.cache.record_signal(sig); n=0
        for reg in list(self.handlers):
            if self._matches(reg,sig):
                try: await reg.handler(sig); n+=1
                except Exception: logger.exception("handler failed for %s", sig.type)
        return n
    def _headers(self): return {"Authorization":f"Bearer {self.auth_token}"} if self.auth_token else {}
    async def _http_get_json(self, path):
        reader,writer=await asyncio.open_connection(self.host,self.port)
        try:
            writer.write(f"GET {path} HTTP/1.1\r\nHost: {self.host}:{self.port}\r\n".encode() +
                "".join(f"{k}: {v}\r\n" for k,v in self._headers().items()).encode()+b"Connection: close\r\n\r\n")
            await writer.drain()
            raw=b""
            async def _read_all():
                nonlocal raw
                while True:
                    chunk=await reader.read(65536)
                    if not chunk: break
                    raw+=chunk
            await asyncio.wait_for(_read_all(), timeout=10)
            head,_,body=raw.partition(b"\r\n\r\n"); body=body or raw.partition(b"\n\n")[2]
            # handle chunked crudely: strip chunk size lines if present
            if b"transfer-encoding: chunked" in head.lower():
                out=b""; buf=body
                while buf:
                    ln,_,rest=buf.partition(b"\r\n"); 
                    try: size=int(ln.strip(),16)
                    except ValueError: break
                    if size==0: break
                    out+=rest[:size]; buf=rest[size+2:]
                body=out
            if b" 200" not in head.split(b"\r\n")[0]: raise ConnectionError(head.split(b"\r\n")[0].decode(errors="replace"))
            return json.loads(body.decode())
        finally: writer.close()
    async def fetch_state(self) -> dict:
        data=await self._http_get_json("/state"); containers=data.get("containers",{})
        self.cache.prime(containers); self._primed=bool(containers); return containers  # empty snapshot at boot = reconcile not done yet; retry on heartbeat
    async def emit(self, signal_type: str, **kw):
        sig=Signal.create(type=signal_type, container=kw.pop("container","__programmatic__"),
            project_signature=self.project_id, **kw)
        reader,writer=await asyncio.open_connection(self.host,self.port)
        try:
            body=json.dumps(sig.to_dict()).encode()
            writer.write(f"POST /emit HTTP/1.1\r\nHost: {self.host}:{self.port}\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n".encode()+
                "".join(f"{k}: {v}\r\n" for k,v in self._headers().items()).encode()+b"Connection: close\r\n\r\n"+body)
            await writer.drain(); await asyncio.wait_for(reader.read(), timeout=10)
        finally: writer.close()
        return sig
    async def _handle_silence(self):
        if not self.silent:
            self.silent=True; self.cache.apply_failure_mode(self.failure_mode)
            for h in self._silent_handlers:
                try: await h()
                except Exception: logger.exception("silent handler failed")
    async def _stream_once(self):
        if self.transport=="redis":
            from interferon.transports.redis import RedisTransport
            t=RedisTransport(self.redis_url, self.project_id); pats=[f"interferon:{self.project_id or '*'}*"] if self.project_id else ["interferon:*"]
            async for sig in t.subscribe(pats): await self._on_signal(sig)
            return
        if self.transport=="socket":
            from interferon.transports.socket import connect_unix
            async for sig in connect_unix(self.socket_path): await self._on_signal(sig)
            return
        params={}
        if self.project_id: params["project_id"]=self.project_id
        async for sig in connect_sse(host=self.host,port=self.port,params=params,headers=self._headers()): await self._on_signal(sig)
    async def _on_signal(self, sig):
        if sig.type=="heartbeat":
            self.last_heartbeat=time.time()
            if self.prime_on_connect and not self._primed:
                try: await self.fetch_state()
                except Exception: logger.exception("re-prime failed")
            if self.silent:
                self.silent=False
                if self.prime_on_connect:
                    try: await self.fetch_state()
                    except Exception: logger.exception("re-prime failed")
            return
        await self.dispatch(sig)
    async def start(self) -> None:
        self._stopped=False; delay=1.0
        if self.prime_on_connect:
            try: await self.fetch_state()
            except Exception: logger.warning("state priming failed; continuing", exc_info=True)
        self.last_heartbeat=time.time()
        while not self._stopped:
            try:
                stream=asyncio.create_task(self._stream_once())
                while not stream.done():
                    await asyncio.sleep(0.5)
                    if self.last_heartbeat and time.time()-self.last_heartbeat > self.heartbeat_interval*2:
                        await self._handle_silence()
                await stream; delay=1.0
            except asyncio.CancelledError: stream.cancel(); raise
            except Exception:
                logger.warning("stream dropped; reconnecting in %ss", delay, exc_info=True)
                await self._handle_silence()
                if self._stopped: break
                await asyncio.sleep(delay); delay=min(delay*2,30)
                if self.prime_on_connect:
                    try: await self.fetch_state()
                    except Exception: logger.warning('re-prime on reconnect failed', exc_info=True)
    def stop(self): self._stopped=True
    # compatibility: run()
    async def run(self): await self.start()
    def state(self, container: str): return self.cache.get(container)
    def all_states(self): return self.cache.all()
