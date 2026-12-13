"""Prometheus metrics (§5.5): stdlib-only counters + text render."""
from collections import defaultdict
class Metrics:
    def __init__(self):
        self.emitted=defaultdict(int); self.dropped=defaultdict(int); self.debounced=defaultdict(int)
        self.refractory=defaultdict(int); self.ttl_exp=defaultdict(int); self.ttl_ren=defaultdict(int)
        self.cascade=defaultdict(int); self.transitions=defaultdict(int); self.store_writes=defaultdict(int)
        self.subtasks=defaultdict(int); self.docker_reconnects=0; self.subscribers=0
        self.heartbeat_ts=0.0; self.last_tick=0.0; self.state_rows={}; self.log_rows=0; self.log_flushed=0; self.pending={}
    @staticmethod
    def _esc(v): return str(v).replace("\\","\\\\").replace('"','\\"')
    def render(self) -> str:
        L=[]
        def c(name, labels, val): L.append(f"{name}{{{','.join(f'{k}=\"{self._esc(v)}\"' for k,v in labels.items())}}} {val}" if labels else f"{name} {val}")
        for (t,p,pr),v in self.emitted.items(): c("interferon_signals_emitted_total",{"type":t,"priority":p,"project":pr},v)
        for (r,p),v in self.dropped.items(): c("interferon_signals_dropped_total",{"reason":r,"priority":p},v)
        for t,v in self.debounced.items(): c("interferon_signals_debounced_total",{"type":t},v)
        for t,v in self.pending.items(): c("interferon_signals_debounce_pending",{"type":t},v)
        for t,v in self.refractory.items(): c("interferon_refractory_suppressed_total",{"type":t},v)
        for t,v in self.ttl_exp.items(): c("interferon_ttl_expirations_total",{"type":t},v)
        for t,v in self.ttl_ren.items(): c("interferon_ttl_renewals_total",{"type":t},v)
        for cont,v in self.cascade.items(): c("interferon_cascade_suppressed_total",{"container":cont},v)
        for (cont,f,t),v in self.transitions.items(): c("interferon_state_transitions_total",{"container":cont,"from_state":f,"to_state":t},v)
        for o,v in self.state_rows.items(): c("interferon_state_rows",{"origin":o},v)
        for r,v in self.store_writes.items(): c("interferon_state_store_writes_total",{"result":r},v)
        for s,v in self.subtasks.items(): c("interferon_subtask_restarts_total",{"subtask":s},v)
        L.append(f"interferon_state_log_rows {self.log_rows}"); L.append(f"interferon_state_log_flushed_total {self.log_flushed}")
        L.append(f"interferon_subscriber_count {self.subscribers}"); L.append(f"interferon_heartbeat_timestamp {self.heartbeat_ts}")
        L.append(f"interferon_event_loop_last_tick {self.last_tick}"); L.append(f"interferon_docker_reconnects_total {self.docker_reconnects}")
        return "\n".join(L)+"\n"
