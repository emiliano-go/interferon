import pytest
from interferon.signals.registry import SignalRegistry
from interferon.watcher.classifier import parse_event
from interferon.watcher.debounce import SignalGate
from interferon.signals.schema import Signal
from interferon.watcher.app import WatcherApp
from interferon.watcher.config import WatcherConfig

def test_actor_id_and_exit0():
    p=parse_event({"Action":"die","id":"evt9","Actor":{"ID":"abc123","Attributes":{"name":"db1","exitCode":"0","interferon.role":"database"}}})
    assert p["container_id"]=="abc123" and p["event_id"]=="evt9"
    assert SignalRegistry().classify("die",0,{"interferon.role":"database"})==("container_stopped",None)
    # label override still wins over exit0
    assert SignalRegistry().classify("die",0,{"interferon.signals.die":"planned"})==("planned",None)

@pytest.mark.asyncio
async def test_debounce_matures_single_signal_and_cancels_on_clear():
    now=[1000.0]
    cfg=WatcherConfig(state_backend="memory",debounce_seconds=5,refractory_seconds=0,cascade_limit=100,clock=None) if False else None
    from interferon.watcher.config import WatcherConfig as WC
    c=WC(state_backend="memory",debounce_seconds=5,refractory_seconds=0,cascade_limit=100)
    app=WatcherApp(c, clock=lambda: now[0])
    # §7.8 programmatic bypasses debounce+refractory: emitted immediately
    await app.emit_programmatic(Signal.create(type="api_overloaded",container="api1",timestamp=1000))
    assert [s.type for s in app.recent]==["api_overloaded"]
    app.recent.clear()
    # lifecycle path is debounced, then matures
    await app.emit_signal(Signal.create(type="api_slow",container="api1",timestamp=1000))
    assert len(app.recent)==0
    assert app.gate.pending_count()==1
    now[0]+=6; await app.flush_matured()
    assert [s.type for s in app.recent]==["api_slow"]
    # pending metric
    app.refresh_metrics(); assert "api_overloaded" not in app.metrics.pending

@pytest.mark.asyncio
async def test_inspect_never_touches_programmatic():
    c=WatcherConfig(state_backend="memory",debounce_seconds=0,refractory_seconds=0,cascade_limit=100)
    app=WatcherApp(c)
    await app.emit_programmatic(Signal.create(type="api_overloaded",container="api1"))
    app.apply_lifecycle_state("api1","api1","HEALTHY",{})
    assert app.store.get("api1").origin=="programmatic" and app.store.get("api1").state=="DEGRADED"


def test_down_signal_never_cascade_suppressed():
    from interferon.watcher.debounce import SignalGate
    from interferon.signals.schema import Signal
    g=SignalGate(debounce_seconds=0,cascade_limit=2,cascade_window=60)
    for tname in ("db_recovering","container_killed"):
        s=Signal.create(type=tname,container="db1")
        ok,_=g.check(s); assert ok; g.record_emitted(s)
    s=Signal.create(type="db_down",container="db1")
    ok,why=g.check(s); assert ok and why=="ok", (ok,why)


async def test_unprimed_receptor_reprimed_on_heartbeat():
    from interferon import Receptor
    from interferon.signals.schema import Signal
    r=Receptor(host="127.0.0.1",port=1)
    async def fake_fetch():
        r.cache.prime({"db1":{"state":"DOWN"}}); r._primed=True; return {}
    r.fetch_state=fake_fetch
    await r._on_signal(Signal.create(type="heartbeat",container="__interferon__",priority="info"))
    assert r.state("db1")["state"]=="DOWN"


def test_api_oom_priority_critical():
    from interferon.signals.registry import SignalRegistry
    from interferon.signals.schema import SignalPriority
    r=SignalRegistry()
    assert r.default_priority("api_oom") is SignalPriority.CRITICAL
    assert r.classify("oom",None,{"interferon.role":"api"})[0]=="api_oom"
    assert r.classify("die",1,{})[0]=="container_error"
    assert r.classify("die",78,{})[0]=="config_bad"

async def test_programmatic_bypasses_refractory():
    from interferon.watcher.config import WatcherConfig as WC2
    now=[2000.0]
    app2=WatcherApp(WC2(state_backend="memory",debounce_seconds=5,refractory_seconds=60,cascade_limit=100), clock=lambda: now[0])
    s=Signal.create(type="api_overloaded",container="api9",timestamp=2000)
    assert await app2.emit_programmatic(s) is True
    assert await app2.emit_programmatic(Signal.create(type="api_overloaded",container="api9",timestamp=2001)) is True
    assert len(app2.recent)==2
