import asyncio, time
import pytest
from interferon.signals.schema import Signal, SignalPriority
from interferon.signals.registry import SignalRegistry
from interferon.watcher.classifier import classify_event
from interferon.watcher.debounce import SignalGate
from interferon.watcher.ttl import TTLRegistry
from interferon.watcher.replicas import aggregate_signal
from interferon.watcher.store import MemoryStateStore, SqliteStateStore, StateRow, make_store
from interferon.watcher.config import WatcherConfig
from interferon.transports.sse import matches_filters

def test_schema_validation():
    with pytest.raises(ValueError): Signal.create(type="Bad Type!", container="x")
    with pytest.raises(ValueError): Signal.create(type="db_down", container="x", reason="Bad-Reason")
    with pytest.raises(ValueError): Signal.create(type="db_down", container="x", ttl=0)
    s=Signal.from_dict({"type":"db_down","container":"db","timestamp":1,"priority":"critical"})
    assert s.priority.value=="critical" and s.to_dict()["priority"]=="critical"

def test_classification_priority_chain():
    reg=SignalRegistry()
    assert reg.classify("die",1,{"interferon.signals.die":"custom","interferon.signals.die.reason":"planned"})==("custom","planned")
    assert reg.classify("die",1,{"interferon.role":"database"})==("db_down",None)
    assert reg.classify("die",78,{})==("config_bad",None)
    assert reg.classify("die",137,{})==("container_killed",None)
    assert reg.classify("die",0,{})==("container_stopped",None)
    assert reg.classify("create",None,{})==(None,None)
    ev={"Action":"die","Actor":{"Attributes":{"name":"db1","exitCode":"1","interferon.role":"database","image":"pg:15","com.docker.compose.project":"app"}},"id":"evt1"}
    s=classify_event(ev,registry=reg); assert s.type=="db_down" and s.priority==SignalPriority.CRITICAL and s.project_signature=="app"

def test_gate_debounce_refractory_cascade():
    now=[1000.0]; g=SignalGate(debounce_seconds=5,refractory_seconds=10,cascade_limit=2,cascade_window=30,clock=lambda:now[0])
    w=Signal.create(type="db_degraded",container="db",timestamp=1000)
    assert g.check(w)==(False,"debounced"); now[0]+=6
    assert g.check(w)==(True,"ok"); g.record_emitted(w)
    assert g.check(w)==(False,"refractory")  # second immediate (debounce cleared)
    crit=Signal.create(type="db_down",container="db",priority="critical",timestamp=1000)
    assert g.check(crit)==(True,"ok")  # critical bypasses both
    # cascade: fill window
    g2=SignalGate(debounce_seconds=0,refractory_seconds=0,cascade_limit=2,cascade_window=30,clock=lambda:now[0])
    for i in range(2):
        s=Signal.create(type=f"t{i}",container="c",timestamp=now[0]); assert g2.check(s)[0]; g2.record_emitted(s)
    s=Signal.create(type="t3",container="c",timestamp=now[0]); assert g2.check(s)==(False,"cascade_notify")
    s=Signal.create(type="t4",container="c",timestamp=now[0]); assert g2.check(s)==(False,"cascade")

def test_ttl_renewal_and_expiry():
    tr=TTLRegistry(clock=lambda:100.0)
    s=Signal.create(type="db_degraded",container="db",reason="replica_lag",ttl=10,timestamp=100)
    assert tr.track(s) is False
    s2=Signal.create(type="db_degraded",container="db",reason="replica_lag",ttl=10,timestamp=105)
    assert tr.track(s2) is True and tr.renewals==1
    out=tr.pop_expired(now=200); assert len(out)==1 and out[0].type=="db_degraded_expired" and out[0].priority.value=="info"

def test_replicas():
    assert aggregate_signal("db",3,3)==("db_healthy","info",None,{"healthy_replicas":3,"total_replicas":3})
    assert aggregate_signal("db",2,3)==("db_degraded","warning","partial_failure",{"healthy_replicas":2,"total_replicas":3})
    assert aggregate_signal("db",0,3)[0]=="db_down"

def test_memory_store_and_sqlite(tmp_path):
    m=MemoryStateStore(); m.upsert(StateRow("id1","db1","app","DOWN","lifecycle",service="db"))
    assert m.get("id1").state=="DOWN" and m.service_health("db","app")=={"healthy_replicas":0,"total_replicas":1}
    p=str(tmp_path/"s.db"); s=SqliteStateStore(p,append=True,append_flush=3600)
    s.upsert(StateRow("id1","db1","app","DOWN","programmatic",service="db",last_signal="db_down"))
    s.upsert(StateRow("id1","db1","app","HEALTHY","programmatic",service="db"))
    assert s.get("id1").state=="HEALTHY" and s.get("id1").since>=0 and s.log_rows()==2
    s.close()
    s2=make_store("sqlite",p,append=True,append_flush=3600); assert s2.load_all()[0].state=="HEALTHY"; s2.close()
    with pytest.raises(ValueError): make_store("sqlite",p,append=True)  # flush required
    with pytest.raises(ValueError): MemoryStateStore(append=True)

def test_config_validation(monkeypatch):
    monkeypatch.setenv("INTERFERON_TRANSPORT","redis")
    with pytest.raises(ValueError): WatcherConfig.from_env()
    monkeypatch.setenv("INTERFERON_TRANSPORT","sse"); monkeypatch.setenv("INTERFERON_STATE_APPEND","true")
    with pytest.raises(ValueError): WatcherConfig.from_env()

def test_filters():
    s=Signal.create(type="db_down",container="db",priority="critical",project_signature="app")
    assert matches_filters(s,types="db_*",priority="critical,warning",project_id="app")
    assert not matches_filters(s,types="api_*")

@pytest.mark.asyncio
async def test_app_state_machine_and_recovery(tmp_path):
    from interferon.watcher.app import WatcherApp
    cfg=WatcherConfig(state_backend="memory",debounce_seconds=0,refractory_seconds=0,cascade_limit=100,recovering_grace_seconds=0,project_id="app")
    app=WatcherApp(cfg)
    ev_die={"Action":"die","Actor":{"Attributes":{"name":"db1","exitCode":"1","interferon.role":"database","com.docker.compose.service":"db","com.docker.compose.project":"app"}}}
    await app.process_event(ev_die)
    assert app.store.get("db1").state=="DOWN"
    types=[s.type for s in app.recent]; assert "db_down" in types
    ev_start={"Action":"start","Actor":{"Attributes":{"name":"db1","interferon.role":"database","com.docker.compose.service":"db"}}}
    await app.process_event(ev_start); assert app.store.get("db1").state=="RECOVERING"
    ev_health={"Action":"health_status","Actor":{"Attributes":{"name":"db1","interferon.role":"database","health":"healthy"}}}
    await app.process_event(ev_health); assert app.store.get("db1").state=="HEALTHY"
    assert any(s.type=="db_healthy" for s in app.recent)

@pytest.mark.asyncio
async def test_app_programmatic_and_ttl_expiry():
    from interferon.watcher.app import WatcherApp
    cfg=WatcherConfig(state_backend="memory",debounce_seconds=0,refractory_seconds=0,cascade_limit=100)
    app=WatcherApp(cfg, clock=lambda:1000.0)
    await app.emit_programmatic(Signal.create(type="api_overloaded",container="api1",ttl=5,timestamp=1000))
    row=app.store.get("api1"); assert row.origin=="programmatic" and row.state=="DEGRADED"
    app.clock=lambda:2000.0; app.ttl.clock=lambda:2000.0
    await app.process_ttl_expiries()
    assert any(s.type=="api_overloaded_expired" for s in app.recent) and app.store.get("api1").state=="HEALTHY"
