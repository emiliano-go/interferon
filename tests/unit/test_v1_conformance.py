"""Spec-conformance regression tests (spec v6 §4-10)."""
from __future__ import annotations
import pytest
from interferon.signals.schema import Signal
from interferon.watcher.app import WatcherApp
from interferon.watcher.config import WatcherConfig
from interferon.watcher.store import make_store, StateRow


def _app(**kw):
    cfg = WatcherConfig(state_backend="memory", debounce_seconds=0, refractory_seconds=0, cascade_limit=100, **kw)
    return WatcherApp(cfg)


async def test_label_override_wins_on_start_after_down():
    app = _app()
    labels = {"interferon.role": "database", "interferon.signals.start": "db_warmup", "name": "db1"}
    ev_die = {"Action": "die", "Actor": {"ID": "cid1", "Attributes": {**labels, "exitCode": "137"}}}
    ev_start = {"Action": "start", "Actor": {"ID": "cid1", "Attributes": labels}}
    await app.process_event(ev_die)
    await app.process_event(ev_start)
    types = [s.type for s in app.recent]
    assert "db_down" in types and "db_warmup" in types and "db_recovering" not in types


async def test_replica_set_emits_aggregate_only():
    app = _app()
    base = {"interferon.role": "database", "com.docker.compose.service": "db", "com.docker.compose.project": "p"}
    for cid, name in [("c1", "db-1"), ("c2", "db-2")]:
        await app.process_event({"Action": "start", "Actor": {"ID": cid, "Attributes": {**base, "name": name}}})
    app.recent.clear()
    await app.process_event({"Action": "die", "Actor": {"ID": "c1", "Attributes": {**base, "name": "db-1", "exitCode": "137"}}})
    types = [s.type for s in app.recent]
    assert "db_down" not in types  # per-container suppressed
    agg = [s for s in app.recent if s.type == "db_degraded"]
    assert agg and agg[0].reason == "partial_failure"
    assert agg[0].metadata["healthy_replicas"] == 1 and agg[0].metadata["total_replicas"] == 2


async def test_ttl_expiry_emits_expired_signal():
    app = _app()
    await app.emit_programmatic(Signal.create(type="db_degraded", container="db1", ttl=0.05))
    app.recent.clear()
    import asyncio
    await asyncio.sleep(0.08)
    await app.process_ttl_expiries()
    assert [s.type for s in app.recent] == ["db_degraded_expired"]


def test_sqlite_fallback_to_memory_when_unwritable(tmp_path):
    store = make_store("sqlite", str(tmp_path / "no-such-dir" / "x.db"))
    assert store.backend == "memory"
    store.upsert(StateRow("c1", "n1", "p", "HEALTHY", "lifecycle"))
    assert store.get("c1").state == "HEALTHY"


def test_programmatic_row_survives_store_reopen(tmp_path):
    p = str(tmp_path / "s.db")
    s1 = make_store("sqlite", p)
    s1.upsert(StateRow("db1", "db1", "p", "DEGRADED", "programmatic", reason="replica_lag", last_signal="db_degraded"))
    s1.close()
    s2 = make_store("sqlite", p)
    row = s2.get("db1")
    assert row.origin == "programmatic" and row.state == "DEGRADED" and row.reason == "replica_lag"
    s2.close()


async def test_auth_required_on_http_endpoints():
    import asyncio, json
    from interferon.watcher.main import WatcherServer
    cfg = WatcherConfig(state_backend="memory", port=0, auth_token="secret")
    app = WatcherApp(cfg)
    srv = WatcherServer(app)
    await srv.start()
    port = srv._server.sockets[0].getsockname()[1]
    async def raw(path, headers=""):
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(f"GET {path} HTTP/1.1\r\nHost: x\r\n{headers}\r\n".encode())
        await w.drain()
        data = await asyncio.wait_for(r.read(4096), 3)
        w.close()
        return data.decode(errors="replace")
    assert "401" in (await raw("/health")).splitlines()[0]
    ok = await raw("/health", "Authorization: Bearer secret\r\n")
    assert "200" in ok.splitlines()[0] and "ok" in ok
    await srv.stop()
