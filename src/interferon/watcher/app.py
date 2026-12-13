"""Watcher application core: state machine, gate pipeline, hub (§4-5,10)."""
from __future__ import annotations
import asyncio, time
from collections import deque
from typing import Any
from interferon.log import get_logger
from interferon.signals.registry import SignalRegistry
from interferon.signals.schema import Signal, SignalPriority
from interferon.transports.sse import matches_filters
from interferon.watcher.classifier import parse_event
from interferon.watcher.config import WatcherConfig
from interferon.watcher.debounce import SignalGate
from interferon.watcher.metrics import Metrics
from interferon.watcher.replicas import aggregate_signal
from interferon.watcher.state import ContainerState
from interferon.watcher.store import StateRow, make_store
from interferon.watcher.ttl import TTLRegistry
logger=get_logger(__name__)

ROLE_PREFIX={"database":"db","api":"api","worker":"worker","cache":"cache","frontend":"frontend"}

class Subscriber:
    def __init__(self, queue: asyncio.Queue, filters: dict):
        self.queue=queue; self.filters=filters

class WatcherApp:
    def __init__(self, config: WatcherConfig|None=None, *, transport=None, clock=time.time):
        self.config=config or WatcherConfig.from_env(); self.cfg=self.config
        self.clock=clock; self.registry=SignalRegistry(); self.metrics=Metrics()
        self.store=make_store(self.cfg.state_backend, self.cfg.state_path, append=self.cfg.state_append, append_flush=self.cfg.state_append_flush)
        self.ttl=TTLRegistry(clock=clock)
        self.gate=SignalGate(debounce_seconds=self.cfg.debounce_seconds, refractory_seconds=self.cfg.refractory_seconds,
            cascade_limit=self.cfg.cascade_limit, cascade_window=self.cfg.cascade_window, clock=clock)
        self.transport=transport; self.subscribers: list[Subscriber]=[]; self.recent: deque[Signal]=deque(maxlen=10)
        self.last_tick=0.0; self.last_heartbeat=0.0; self._grace_tasks: dict[str,asyncio.Task]={}
        self._last_replica_sig: dict[tuple[str,str],tuple[int,int]]={}
    # --- state helpers
    def tick(self): self.last_tick=self.clock()
    def load_store(self):
        n=len(self.store.load_all()); logger.info('state store loaded: %s rows (%s backend)', n, self.store.backend)  # store is source of truth; rows read via store
    def _project(self, labels): return self.cfg.project_id or labels.get("com.docker.compose.project") or labels.get("interferon.project") or ""
    def _upsert(self, cid, name, project, state, origin, service=None, reason=None, last_signal=None, metadata=None):
        now=self.clock(); row=StateRow(cid,name,project,str(state.value if isinstance(state,ContainerState) else state),origin,service,reason,last_signal,now,now,metadata or {})
        try: self.store.upsert(row); self.metrics.store_writes["ok"]+=1
        except Exception: self.metrics.store_writes["error"]+=1; logger.exception("state store write failed")
        return row
    def apply_lifecycle_state(self, cid, name, state, labels):
        if not cid: return
        proj=self._project(labels); svc=labels.get("com.docker.compose.service")
        existing=self.store.get(cid)
        if existing and existing.origin=="programmatic":
            return  # inspect never touches programmatic rows (§5.3)
        self._upsert(cid,name,proj,state,"lifecycle",svc,last_signal=existing.last_signal if existing else None)
    # --- emission pipeline
    async def publish(self, sig: Signal) -> None:
        sig.validate(); self.recent.append(sig)
        self.metrics.emitted[(sig.type,sig.priority.value,sig.project_signature or "")]+=1
        if self.transport is not None:
            try: await self.transport.publish(sig)
            except Exception: logger.exception("transport publish failed")
        dead=[]
        for sub in list(self.subscribers):
            if not matches_filters(sig, **sub.filters):
                continue
            if sub.queue.full():
                # priority eviction: drop oldest info/warning queued item (§5.6)
                evicted=self._evict(sub.queue, sig.priority)
                if evicted is None:
                    if sig.priority==SignalPriority.CRITICAL:  # §4.2 critical never dropped: log + block briefly
                        try: await asyncio.wait_for(sub.queue.put(sig), timeout=1)
                        except asyncio.TimeoutError: logger.error("critical signal blocked on full buffer")
                    else: self.metrics.dropped[("backpressure",sig.priority.value)]+=1
                    continue
            sub.queue.put_nowait(sig)
    _pri_order={"info":0,"warning":1,"critical":2}
    def _evict(self, q: asyncio.Queue, incoming: SignalPriority):
        items=list(q._queue)  # CPython asyncio.Queue internal; fallback below if absent
        for i,it in enumerate(items):
            if self._pri_order[it.priority.value] < self._pri_order[incoming.value]:
                rest=items[:i]+items[i+1:]; q._queue.clear(); q._queue.extend(rest); return it
        return None
    async def emit_signal(self, sig: Signal, *, replay: bool=False, is_renewal: bool=False, programmatic: bool=False) -> bool:
        renewal=self.ttl.track(sig) or is_renewal
        if renewal and sig.ttl is not None: self.metrics.ttl_ren[sig.type]+=1
        if replay:
            self.gate.record_emitted(sig); await self.publish(sig); return True
        allowed,why=self.gate.check(sig, is_renewal=renewal or programmatic, bypass_debounce=programmatic)  # §7.8: programmatic bypasses debounce+refractory, cascade still applies
        if not allowed:
            if why=="debounced": self.metrics.debounced[sig.type]+=1
            elif why=="refractory": self.metrics.refractory[sig.type]+=1
            elif why in ("cascade","cascade_notify"):
                self.metrics.cascade[sig.container]+=1
                if why=="cascade_notify":
                    s2=Signal.create(type="interferon_cascade_suppressed",container=sig.container,priority="warning",
                        project_signature=sig.project_signature,metadata={"suppressed_type":sig.type})
                    self.gate.record_emitted(s2); await self.publish(s2)
            return False
        self.gate.record_emitted(sig); await self.publish(sig); return True
    async def emit_programmatic(self, sig: Signal) -> bool:
        origin="programmatic"
        state="DOWN" if sig.type.endswith("_down") else "DEGRADED" if ("degraded" in sig.type or "overloaded" in sig.type or "slow" in sig.type) else "HEALTHY"
        if sig.type.endswith(("_healthy","_expired")): state="HEALTHY"
        self._upsert(sig.container,sig.container,sig.project_signature or self.cfg.project_id or "",state,origin,reason=sig.reason,last_signal=sig.type,metadata=sig.metadata)
        return await self.emit_signal(sig, programmatic=True)
    # --- event processing
    async def process_event(self, event: dict[str,Any], *, replay: bool=False) -> None:
        self.tick(); p=parse_event(event); action=p["action"] or ""
        labels=p["labels"]; proj=self._project(labels); svc=labels.get("com.docker.compose.service")
        cid=p["container_id"] or p["name"]; name=p["name"]
        sig_name,reason=self.registry.classify(action,p["exit_code"],labels)
        _label_override=labels.get(f"interferon.signals.{action}")
        existing=self.store.get(cid); prev=existing.state if existing else "UNKNOWN"
        role=labels.get("interferon.role"); prefix=ROLE_PREFIX.get(role or "", role)
        # state transitions (§4.6)
        new_state=None
        if action=="destroy":
            self.store.delete(cid); self.gate.cancel(name,sig_name or "")
            return
        if action in ("die","oom","kill"):
            new_state="STOPPED" if action=="die" and p["exit_code"]==0 else "DOWN"
            if action=="die" and p["exit_code"]==0: sig_name="container_stopped"; reason=None
        elif action=="start":
            if prev=="DOWN": new_state="RECOVERING"; sig_name=f"{prefix}_recovering" if prefix else "container_restarted"
            elif prev in ("UNKNOWN","STOPPED"): new_state="HEALTHY"
        elif action=="restart": new_state="HEALTHY" if prev!="DOWN" else "RECOVERING"
        elif action=="stop": new_state="STOPPED"
        elif action=="health_status":
            h=str(labels.get("health","")).lower()
            if h=="healthy":
                new_state="HEALTHY"
                if prev in ("RECOVERING","DOWN","DEGRADED") and prefix: sig_name=f"{prefix}_healthy"
            elif h=="unhealthy": new_state="DEGRADED"; sig_name=f"{prefix}_degraded" if prefix else sig_name
        if new_state in ("HEALTHY","STOPPED") and sig_name is None: self.gate.cancel_container(name)
        if new_state:
            self.metrics.transitions[(name,prev,new_state)]+=1
            self._upsert(cid,name,proj,new_state,"lifecycle",svc,reason=reason,last_signal=sig_name,metadata={"image":p["image"]} if p["image"] else {})
            if new_state=="RECOVERING": self._schedule_grace(cid,name,proj,svc,prefix,labels)
            if new_state=="HEALTHY" and prev=="RECOVERING" and prefix and sig_name is None: sig_name=f"{prefix}_healthy"
            if new_state=="DOWN" and prefix and action!="die": pass
        _replica_agg = self.cfg.replica_aggregation and svc and prefix and action in ("die","oom","start","restart")
        if _replica_agg:
            _h0=self.store.service_health(svc,proj)
            _replica_agg = _h0["total_replicas"]>1
        if _label_override: sig_name=_label_override
        if sig_name and not _replica_agg:  # §4.7 aggregate rather than per-container for replica sets
            sig=self.registry.create_signal(signal_type=sig_name,container=name,exit_code=p["exit_code"],image=p["image"],
                labels=labels,project_signature=proj or None,docker_event_id=p["event_id"],reason=reason)
            await self.emit_signal(sig,replay=replay)
        await self._maybe_replica_aggregate(proj,svc,prefix,labels)
    def _schedule_grace(self,cid,name,proj,svc,prefix,labels):
        if self.cfg.recovering_grace_seconds<=0 or not prefix: return
        async def run():
            try:
                await asyncio.sleep(self.cfg.recovering_grace_seconds)
                row=self.store.get(cid)
                if row and row.state=="RECOVERING":
                    self._upsert(cid,name,proj,"HEALTHY","lifecycle",svc,last_signal=f"{prefix}_healthy")
                    await self.emit_signal(Signal.create(type=f"{prefix}_healthy",container=name,priority="info",project_signature=proj or None,container_labels=labels))
                    await self._maybe_replica_aggregate(proj,svc,prefix,labels)
            except asyncio.CancelledError: pass
            except Exception: logger.exception("grace timer failed")
        old=self._grace_tasks.pop(cid,None)
        if old: old.cancel()
        try: self._grace_tasks[cid]=asyncio.create_task(run())
        except RuntimeError: logger.warning('grace timer dropped: no running event loop')
    async def _maybe_replica_aggregate(self,proj,svc,prefix,labels):
        if not self.cfg.replica_aggregation or not svc or not prefix: return
        h=self.store.service_health(svc,proj)
        if h["total_replicas"]<=1: return
        key=(proj,svc); cur=(h["healthy_replicas"],h["total_replicas"])
        if self._last_replica_sig.get(key)==cur: return
        self._last_replica_sig[key]=cur; agg=aggregate_signal(prefix,h["healthy_replicas"],h["total_replicas"])
        if agg:
            t,prio,reason,meta=agg
            await self.emit_signal(Signal.create(type=t,container=svc,priority=prio,reason=reason,metadata=meta,project_signature=proj or None,container_labels=labels))
    async def flush_matured(self):
        for sig in self.gate.pop_mature():
            allowed,why=self.gate.check(sig, bypass_debounce=True)
            if allowed: self.gate.record_emitted(sig); await self.publish(sig)
            elif why=="cascade": self.metrics.cascade[sig.container]+=1
    async def process_ttl_expiries(self):
        for sig in self.ttl.pop_expired():
            self.metrics.ttl_exp[sig.type.removesuffix("_expired")]+=1
            # programmatic recovery: clear degraded row if healthy expiry
            row=self.store.get(sig.container)
            if row and row.origin=="programmatic": self._upsert(row.container_id,row.container_name,row.project_signature,"HEALTHY","programmatic",row.service,last_signal=sig.type)
            await self.publish(sig)
    async def reemit_nonhealthy(self):
        for row in self.store.load_all():
            if row.state in ("DOWN","DEGRADED") and row.last_signal:
                await self.publish(Signal.create(type=row.last_signal,container=row.container_name,priority=self.registry.default_priority(row.last_signal),project_signature=row.project_signature or None,reason=row.reason))
    # --- snapshots
    def state_snapshot(self):
        containers={}
        for r in self.store.load_all():
            row_snap={"state":r.state,"origin":r.origin,"service":r.service,"reason":r.reason,"since":r.since,"last_signal":r.last_signal,"metadata":r.metadata}
            containers[r.container_name]=row_snap
            if r.container_id and r.container_id!=r.container_name: containers[r.container_id]=row_snap
        return {"backend":self.store.backend,"containers":containers,"services":self.store.all_service_health()}
    def refresh_metrics(self):
        self.metrics.subscribers=len(self.subscribers); self.metrics.heartbeat_ts=self.last_heartbeat; self.metrics.last_tick=self.last_tick
        self.metrics.state_rows=self.store.count_by_origin()
        if hasattr(self.store,"log_rows"): self.metrics.log_rows=self.store.log_rows()
        self.metrics.pending=self.gate.pending_by_type()
