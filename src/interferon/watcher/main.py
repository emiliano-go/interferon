"""Watcher entrypoint: HTTP/SSE server + supervised subtasks (§5, §10)."""
from __future__ import annotations
import asyncio, hmac, json, os, signal, threading, time
from datetime import datetime, timezone
from urllib.parse import parse_qs, urlparse
from interferon.log import get_logger, setup_logging
from interferon.signals.schema import Signal
from interferon.transports.redis import RedisTransport
from interferon.transports.socket import SocketTransport
from interferon.transports.sse import encode_sse
from interferon.watcher.app import Subscriber, WatcherApp
from interferon.watcher.config import WatcherConfig
logger=get_logger(__name__)

def _iso(ts): return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") if ts else None

MAX_BODY_BYTES = 65536  # signals are small; anything larger is rejected before reading
MAX_HEADERS = 100

class WatcherServer:
    def __init__(self, app: WatcherApp):
        self.app=app; self.cfg=app.config; self._server=None
    async def start(self):
        self._server=await asyncio.start_server(self._handle, "0.0.0.0", self.cfg.port)
    async def stop(self):
        if self._server: self._server.close(); await self._server.wait_closed()
    def _authed(self, headers):
        if not self.cfg.auth_token: return True
        return hmac.compare_digest(headers.get("authorization",""), f"Bearer {self.cfg.auth_token}")
    async def _send(self, w, code, body: bytes, ctype="application/json"):
        reason={200:"OK",400:"Bad Request",401:"Unauthorized",404:"Not Found",413:"Payload Too Large",503:"Service Unavailable"}[code]
        w.write(f"HTTP/1.1 {code} {reason}\r\nContent-Type: {ctype}\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()+body)
        await w.drain()
    async def _handle(self, reader, writer):
        try: await self._handle_inner(reader, writer)
        except (BrokenPipeError, ConnectionResetError): logger.debug('client disconnected during request')
        except asyncio.CancelledError: raise
        except Exception: logger.exception("http handler error")
        finally:
            try: writer.close()
            except Exception: logger.debug('error closing client connection', exc_info=True)
    async def _handle_inner(self, reader, writer):
        line=await asyncio.wait_for(reader.readline(), timeout=10)
        if not line: return
        parts=line.decode(errors="replace").split()
        if len(parts)<2: return
        method, target = parts[0], parts[1]; headers={}
        while len(headers) <= MAX_HEADERS:
            h=await asyncio.wait_for(reader.readline(), timeout=10)
            if h in (b"\r\n",b"\n",b""): break
            k,_,v=h.decode(errors="replace").partition(":"); headers[k.strip().lower()]=v.strip()
        else:
            return await self._send(writer,400,b'{"error":"too many headers"}')
        try: n=int(headers.get("content-length") or 0)
        except ValueError: return await self._send(writer,400,b'{"error":"invalid content-length"}')
        if n<0 or n>MAX_BODY_BYTES:
            logger.warning("rejecting oversized body: content-length=%s path=%s", n, target)
            return await self._send(writer,413,b'{"error":"payload too large"}')
        body=await reader.readexactly(n) if n else b""
        u=urlparse(target); path=u.path; qs={k:v[0] for k,v in parse_qs(u.query).items()}
        if not self._authed(headers): return await self._send(writer,401,b'{"error":"unauthorized"}')
        app=self.app
        if path=="/health":
            stale = app.last_tick and (time.time()-app.last_tick > self.cfg.liveness_timeout)
            if stale: return await self._send(writer,503,json.dumps({"status":"unhealthy","last_tick":_iso(app.last_tick),"reason":"event_loop_stale"}).encode())
            return await self._send(writer,200,json.dumps({"status":"ok","last_tick":_iso(app.last_tick),"last_heartbeat":_iso(app.last_heartbeat),"subscriber_count":len(app.subscribers)}).encode())
        if path=="/state": return await self._send(writer,200,json.dumps(app.state_snapshot()).encode())
        if path=="/status":
            return await self._send(writer,200,json.dumps({"subscribers":len(app.subscribers),"buffer_size":self.cfg.max_buffer_size,"last_tick":app.last_tick,"recent_signals":[s.to_dict() for s in app.recent]}).encode())
        if path=="/metrics":
            app.refresh_metrics(); return await self._send(writer,200,app.metrics.render().encode(),"text/plain; version=0.0.4")
        if path=="/emit" and method=="POST":
            try: data=json.loads(body or b"{}"); sig=Signal.from_dict({**data,"container":data.get("container","__programmatic__")})
            except Exception as e: return await self._send(writer,400,json.dumps({"error":str(e)}).encode())
            ok=await app.emit_programmatic(sig); return await self._send(writer,200,json.dumps({"accepted":ok,"signal":sig.to_dict()}).encode())
        if path=="/signals":
            if self.cfg.transport!="sse": return await self._send(writer,503,b'{"error":"sse transport not active"}')
            return await self._stream(writer, qs)
        return await self._send(writer,404,b'{"error":"not found"}')
    async def _stream(self, writer, qs):
        app=self.app; q: asyncio.Queue=asyncio.Queue(maxsize=self.cfg.max_buffer_size)
        sub=Subscriber(q, {"types":qs.get("types"),"priority":qs.get("priority"),"project_id":qs.get("project_id"),"reason":qs.get("reason")})
        app.subscribers.append(sub); app.metrics.subscribers=len(app.subscribers)
        try:
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\n\r\n"); await writer.drain()
            while True:
                try: sig=await asyncio.wait_for(q.get(), timeout=15)
                except (asyncio.TimeoutError, TimeoutError): continue
                writer.write(encode_sse(sig)); await asyncio.wait_for(writer.drain(), timeout=1)
        except (BrokenPipeError, ConnectionResetError): logger.debug('SSE subscriber disconnected')
        finally:
            if sub in app.subscribers: app.subscribers.remove(sub)

async def _supervise(app, name, factory):
    delay=1.0
    while True:
        try: await factory(); return
        except asyncio.CancelledError: raise
        except Exception:
            app.metrics.subtasks[name]+=1; logger.exception("subtask %s crashed; restarting in %ss", name, delay)
            await asyncio.sleep(delay); delay=min(delay*2,30)

async def _heartbeat_loop(app):
    while True:
        app.last_heartbeat=app.clock()
        await app.publish(Signal.create(type="heartbeat",container="__interferon__",priority="info",project_signature=app.cfg.project_id,metadata={"subscriber_count":len(app.subscribers)}))
        await asyncio.sleep(max(app.cfg.heartbeat_interval,0.1))
async def _ttl_loop(app):
    while True: await app.process_ttl_expiries(); await asyncio.sleep(0.5)
async def _tick_loop(app):
    while True: app.tick(); await asyncio.sleep(1.0)
async def _debounce_loop(app):
    while True: await app.flush_matured(); await asyncio.sleep(0.5)
async def _append_flush_loop(app):
    while True:
        if hasattr(app.store,"flush_log"): app.metrics.log_flushed+=app.store.flush_log()
        await asyncio.sleep(60)

def _self_terminate_thread(app):
    def run():
        while True:
            time.sleep(1)
            if app.last_tick and time.time()-app.last_tick > app.cfg.liveness_timeout:
                logger.error("liveness stale; self-terminating"); os._exit(1)
    threading.Thread(target=run, daemon=True, name="interferon-self-terminate").start()

async def main() -> None:
    cfg=WatcherConfig.from_env(); setup_logging(cfg.log_level)
    if not cfg.auth_token:
        logger.warning("INTERFERON_AUTH_TOKEN is unset: watcher HTTP API is unauthenticated (anyone who can reach the port can emit signals). Set a token in production.")
    transport=None
    if cfg.transport=="redis": transport=RedisTransport(cfg.redis_url, cfg.project_id)
    elif cfg.transport=="socket": transport=SocketTransport(cfg.socket_path)
    app=WatcherApp(cfg, transport=transport); app.load_store(); app.tick()
    if cfg.self_terminate: _self_terminate_thread(app)
    if isinstance(transport, SocketTransport): await transport.start()
    server=WatcherServer(app); await server.start()
    tasks=[asyncio.create_task(_supervise(app,"heartbeat_timer",lambda:_heartbeat_loop(app))),
           asyncio.create_task(_supervise(app,"ttl_registry",lambda:_ttl_loop(app))),
           asyncio.create_task(_supervise(app,"tick",lambda:_tick_loop(app))),
           asyncio.create_task(_supervise(app,"debounce_scheduler",lambda:_debounce_loop(app)))]
    if cfg.state_append: tasks.append(asyncio.create_task(_supervise(app,"append_flush",lambda:_append_flush_loop(app))))
    docker_task=None
    try:
        from interferon.watcher.listener import DockerAdapter, DockerListener
        async def on_event(ev):
            try: await app.process_event(ev)
            except Exception: logger.exception("event processing failed")  # per-event isolation §10.3
        adapter=DockerAdapter()
        listener=DockerListener(on_event,
            on_reconnect=lambda: reconcile(app, adapter, inspect_only=True),
            on_disconnect=lambda: setattr(app.metrics, "docker_reconnects", app.metrics.docker_reconnects+1))
        from interferon.watcher.reconciler import reconcile
        async def _docker():
            try: await reconcile(app, adapter, cfg.reconcile_window)
            except Exception: logger.exception("initial reconcile failed")
            await listener.start()
        docker_task=asyncio.create_task(_supervise(app,"docker_event_loop",_docker))
        tasks.append(docker_task)
    except Exception: logger.warning("Docker listener unavailable; serving HTTP only", exc_info=True)
    logger.info("interferon watcher listening on :%s transport=%s backend=%s", cfg.port, cfg.transport, app.store.backend)
    stop=asyncio.Event(); loop=asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM): loop.add_signal_handler(sig, stop.set)
    await stop.wait()
    for t in tasks: t.cancel()
    await server.stop()
    if transport and hasattr(transport,"close"): await transport.close()
    app.store.close()

if __name__=="__main__": asyncio.run(main())
