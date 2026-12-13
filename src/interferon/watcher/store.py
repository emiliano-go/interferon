"""State store: sqlite (default) / memory, optional append log (§4.15/4.16)."""
from __future__ import annotations
import json, sqlite3, time
from dataclasses import dataclass, field
from typing import Any
from interferon.log import get_logger
logger=get_logger(__name__)

@dataclass(slots=True)
class StateRow:
    container_id: str; container_name: str; project_signature: str; state: str; origin: str
    service: str|None=None; reason: str|None=None; last_signal: str|None=None
    since: float=0.0; updated_at: float=0.0; metadata: dict[str,Any]=field(default_factory=dict)
    def to_dict(self):
        return {"container_id":self.container_id,"container_name":self.container_name,"service":self.service,
                "project_signature":self.project_signature,"state":self.state,"origin":self.origin,"reason":self.reason,
                "last_signal":self.last_signal,"since":self.since,"updated_at":self.updated_at,"metadata":self.metadata}
    @classmethod
    def from_dict(cls,d):
        return cls(container_id=d["container_id"],container_name=d.get("container_name",d["container_id"]),
            project_signature=d.get("project_signature",""),state=d["state"],origin=d.get("origin","lifecycle"),
            service=d.get("service"),reason=d.get("reason"),last_signal=d.get("last_signal"),
            since=float(d.get("since",0)),updated_at=float(d.get("updated_at",0)),metadata=d.get("metadata") or {})

class MemoryStateStore:
    backend="memory"
    def __init__(self, append: bool=False, append_flush: float|None=None):
        if append: raise ValueError("append mode requires sqlite backend")
        self._rows: dict[str,StateRow]={}
    def load_all(self): return list(self._rows.values())
    def get(self,cid): return self._rows.get(cid)
    def upsert(self,row:StateRow):
        old=self._rows.get(row.container_id)
        if old and old.state==row.state: row.since=old.since
        self._rows[row.container_id]=row
    def delete(self,cid): self._rows.pop(cid,None)
    def count_by_origin(self):
        c={"lifecycle":0,"programmatic":0}
        for r in self._rows.values(): c[r.origin]=c.get(r.origin,0)+1
        return c
    def service_health(self, service, project):
        rows=[r for r in self._rows.values() if r.service==service and r.project_signature==project]
        return {"healthy_replicas":sum(r.state=="HEALTHY" for r in rows),"total_replicas":len(rows)}
    def all_service_health(self):
        out={}
        for r in self._rows.values():
            if r.service: out.setdefault(r.service,self.service_health(r.service,r.project_signature))
        return out
    def close(self): pass

_SCHEMA="""CREATE TABLE IF NOT EXISTS state(container_id TEXT PRIMARY KEY,container_name TEXT NOT NULL,service TEXT,project_signature TEXT NOT NULL,state TEXT NOT NULL,origin TEXT NOT NULL,reason TEXT,last_signal TEXT,since REAL NOT NULL,updated_at REAL NOT NULL,metadata TEXT);
CREATE INDEX IF NOT EXISTS idx_state_service ON state(service,project_signature);
CREATE TABLE IF NOT EXISTS state_log(id INTEGER PRIMARY KEY AUTOINCREMENT,container_id TEXT NOT NULL,service TEXT,project_signature TEXT NOT NULL,from_state TEXT,to_state TEXT NOT NULL,origin TEXT NOT NULL,reason TEXT,signal TEXT,timestamp REAL NOT NULL);
CREATE INDEX IF NOT EXISTS idx_log_timestamp ON state_log(timestamp);"""

class SqliteStateStore(MemoryStateStore):
    backend="sqlite"
    def __init__(self, path: str, append: bool=False, append_flush: float|None=None):
        if append and append_flush is None: raise ValueError("INTERFERON_STATE_APPEND_FLUSH is required when append mode is enabled")
        self.path=path; self.append=append; self.append_flush=append_flush
        self._db=sqlite3.connect(path); self._db.row_factory=sqlite3.Row; self._db.executescript(_SCHEMA); self._db.commit()
        self.flush_log() if append else None
    def load_all(self):
        return [StateRow(r["container_id"],r["container_name"],r["project_signature"],r["state"],r["origin"],r["service"],r["reason"],r["last_signal"],r["since"],r["updated_at"],json.loads(r["metadata"] or "{}")) for r in self._db.execute("SELECT * FROM state")]
    def get(self,cid):
        r=self._db.execute("SELECT * FROM state WHERE container_id=?",(cid,)).fetchone()
        return StateRow(r["container_id"],r["container_name"],r["project_signature"],r["state"],r["origin"],r["service"],r["reason"],r["last_signal"],r["since"],r["updated_at"],json.loads(r["metadata"] or "{}")) if r else None
    def upsert(self,row:StateRow):
        old=self.get(row.container_id)
        if old and old.state==row.state: row.since=old.since
        self._db.execute("""INSERT INTO state VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(container_id) DO UPDATE SET container_name=excluded.container_name,service=excluded.service,project_signature=excluded.project_signature,state=excluded.state,origin=excluded.origin,reason=excluded.reason,last_signal=excluded.last_signal,since=CASE WHEN state.state!=excluded.state THEN excluded.since ELSE state.since END,updated_at=excluded.updated_at,metadata=excluded.metadata""",
            (row.container_id,row.container_name,row.service,row.project_signature,row.state,row.origin,row.reason,row.last_signal,row.since,row.updated_at,json.dumps(row.metadata)))
        if self.append:
            self._db.execute("INSERT INTO state_log(container_id,service,project_signature,from_state,to_state,origin,reason,signal,timestamp) VALUES(?,?,?,?,?,?,?,?,?)",
                (row.container_id,row.service,row.project_signature,old.state if old else None,row.state,row.origin,row.reason,row.last_signal,time.time()))
        self._db.commit()
        if self.append: self.flush_log()
    def delete(self,cid): self._db.execute("DELETE FROM state WHERE container_id=?",(cid,)); self._db.commit()
    def count_by_origin(self):
        return {r["origin"]:r["n"] for r in self._db.execute("SELECT origin,count(*) n FROM state GROUP BY origin")}
    def service_health(self,service,project):
        r=self._db.execute("SELECT count(*) total, COALESCE(sum(state='HEALTHY'),0) healthy FROM state WHERE service=? AND project_signature=?",(service,project)).fetchone()
        return {"healthy_replicas":int(r["healthy"]),"total_replicas":int(r["total"])}
    def all_service_health(self):
        keys=self._db.execute("SELECT DISTINCT service,project_signature FROM state WHERE service IS NOT NULL").fetchall()
        return {k["service"]:self.service_health(k["service"],k["project_signature"]) for k in keys}
    def log_rows(self): return int(self._db.execute("SELECT count(*) n FROM state_log").fetchone()["n"]) if self.append else 0
    def flush_log(self):
        if not self.append or self.append_flush is None: return 0
        cur=self._db.execute("DELETE FROM state_log WHERE timestamp < ?",(time.time()-self.append_flush,)); self._db.commit(); return cur.rowcount or 0
    def close(self): self._db.close()

def make_store(backend: str, path: str, append: bool=False, append_flush: float|None=None) -> MemoryStateStore:
    if backend=="memory": return MemoryStateStore(append=append, append_flush=append_flush)
    if backend!="sqlite": raise ValueError(f"unknown state backend: {backend}")
    try: return SqliteStateStore(path, append=append, append_flush=append_flush)
    except Exception as e:
        if append: raise
        logger.warning("sqlite store unavailable (%s); falling back to memory", e); return MemoryStateStore()
