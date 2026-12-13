"""Loopback integration: real watcher HTTP/SSE + async & sync receptors (no Docker)."""
import asyncio
import pytest
from interferon import Receptor, SyncReceptor
from interferon.watcher.app import WatcherApp
from interferon.watcher.config import WatcherConfig
from interferon.watcher.main import WatcherServer, _heartbeat_loop

@pytest.fixture()
async def watcher():
    cfg=WatcherConfig(port=18765,state_backend="memory",debounce_seconds=0,refractory_seconds=0,cascade_limit=100,heartbeat_interval=0.5)
    app=WatcherApp(cfg); srv=WatcherServer(app); await srv.start(); asyncio.create_task(_heartbeat_loop(app))
    yield app,18765
    await srv.stop()

@pytest.mark.asyncio
async def test_sse_receptor_receives_and_primes(watcher):
    app,port=watcher
    await app.process_event({"Action":"die","Actor":{"Attributes":{"name":"db1","exitCode":"1","interferon.role":"database","com.docker.compose.project":"app"}}})
    r=Receptor(host="127.0.0.1",port=port,heartbeat_interval=0.5)
    got=[]
    @r.on("db_down")
    async def h(sig): got.append(sig.type)
    @r.on("heartbeat")
    async def hb(sig): pass
    task=asyncio.create_task(r.start())
    try:
        for _ in range(50):
            if app.subscribers: break
            await asyncio.sleep(0.1)
        await app.process_event({"Action":"die","Actor":{"Attributes":{"name":"db2","exitCode":"1","interferon.role":"database"}}})
        for _ in range(30):
            if got: break
            await asyncio.sleep(0.1)
        assert "db_down" in got
        st=r.state("db1"); assert st and st["state"]=="DOWN"  # primed from /state
        snap=await r.fetch_state(); assert "db1" in snap
    finally:
        r.stop(); task.cancel()
        try: await task
        except asyncio.CancelledError: pass

@pytest.mark.asyncio
async def test_emit_roundtrip_and_health(watcher):
    app,port=watcher
    r=Receptor(host="127.0.0.1",port=port,heartbeat_interval=0.5)
    await r.emit("api_overloaded",reason="queue_depth_exceeded",metadata={"queue_depth":9})
    assert any(s.type=="api_overloaded" for s in app.recent)
    row=app.store.get("__programmatic__"); assert row and row.origin=="programmatic"

def test_sync_receptor_background(watcher_sync):
    import time
    app,port=watcher_sync; got=[]
    r=SyncReceptor(host="127.0.0.1",port=port,heartbeat_interval=0.5)
    @r.on("db_down")
    def h(sig): got.append(sig.type)
    # publish before connect; priming should give state, live event after
    r.start_background()
    try:
        for _ in range(50):
            if app.subscribers: break
            time.sleep(0.1)
        import http.client, json as _j
        from interferon.signals.schema import Signal as _S
        _sig=_S.create(type="db_down",container="db9",priority="critical")
        _c=http.client.HTTPConnection("127.0.0.1",port,timeout=5)
        _c.request("POST","/emit",body=_j.dumps(_sig.to_dict()).encode(),headers={"Content-Type":"application/json"})
        _resp=_c.getresponse(); _resp.read(); _c.close()
        for _ in range(30):
            if got: break
            time.sleep(0.1)
        assert "db_down" in got
    finally: r.stop()

@pytest.fixture()
def watcher_sync():
    import threading
    cfg=WatcherConfig(port=18766,state_backend="memory",debounce_seconds=0,refractory_seconds=0,cascade_limit=100,heartbeat_interval=0.5)
    app=WatcherApp(cfg); srv=WatcherServer(app)
    async def run():
        await srv.start(); asyncio.create_task(_heartbeat_loop(app)); await asyncio.sleep(3600)
    th=threading.Thread(target=lambda: asyncio.run(run()),daemon=True); th.start()
    import time; time.sleep(0.5)
    yield app,18766
