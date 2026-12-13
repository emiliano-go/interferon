"""Watcher configuration from environment (§5.2)."""
from __future__ import annotations
import os
from dataclasses import dataclass

def _f(name, default):
    v=os.environ.get(name); return float(v) if v not in (None,"") else default
def _i(name, default):
    v=os.environ.get(name); return int(float(v)) if v not in (None,"") else default
def _b(name, default):
    v=os.environ.get(name); return default if v is None else v.strip().lower() in ("1","true","yes","on")

@dataclass
class WatcherConfig:
    port: int=8765; refractory_seconds: float=10.0; debounce_seconds: float=5.0
    cascade_limit: int=5; cascade_window: float=30.0; replica_aggregation: bool=True
    transport: str="sse"; redis_url: str|None=None; socket_path: str="/tmp/interferon.sock"
    log_level: str="INFO"; project_id: str|None=None; auth_token: str|None=None
    max_buffer_size: int=1000; backpressure_policy: str="drop"; heartbeat_interval: float=5.0
    reconcile_window: float=300.0; failure_mode: str="freeze"; state_backend: str="sqlite"
    state_path: str="/data/interferon.db"; state_append: bool=False; state_append_flush: float|None=None
    liveness_timeout: float=15.0; self_terminate: bool=False; recovering_grace_seconds: float=10.0
    docker_socket: str="/var/run/docker.sock"
    @classmethod
    def from_env(cls) -> "WatcherConfig":
        cfg=cls(port=_i("INTERFERON_PORT",8765), refractory_seconds=_f("INTERFERON_REFRACTORY_SECONDS",10),
            debounce_seconds=_f("INTERFERON_DEBOUNCE_SECONDS",5), cascade_limit=_i("INTERFERON_CASCADE_LIMIT",5),
            cascade_window=_f("INTERFERON_CASCADE_WINDOW_SECONDS",30), replica_aggregation=_b("INTERFERON_REPLICA_AGGREGATION",True),
            transport=os.environ.get("INTERFERON_TRANSPORT","sse").lower(), redis_url=os.environ.get("INTERFERON_REDIS_URL"),
            socket_path=os.environ.get("INTERFERON_SOCKET_PATH","/tmp/interferon.sock"),
            log_level=os.environ.get("INTERFERON_LOG_LEVEL","INFO"), project_id=os.environ.get("INTERFERON_PROJECT_ID"),
            auth_token=os.environ.get("INTERFERON_AUTH_TOKEN"), max_buffer_size=_i("INTERFERON_MAX_BUFFER_SIZE",1000),
            backpressure_policy=os.environ.get("INTERFERON_BACKPRESSURE_POLICY","drop").lower(),
            heartbeat_interval=_f("INTERFERON_HEARTBEAT_INTERVAL",5), reconcile_window=_f("INTERFERON_RECONCILE_WINDOW",300),
            failure_mode=os.environ.get("INTERFERON_FAILURE_MODE","freeze").lower(),
            state_backend=os.environ.get("INTERFERON_STATE_BACKEND","sqlite").lower(),
            state_path=os.environ.get("INTERFERON_STATE_PATH","/data/interferon.db"),
            state_append=_b("INTERFERON_STATE_APPEND",False),
            state_append_flush=_f("INTERFERON_STATE_APPEND_FLUSH",None) if os.environ.get("INTERFERON_STATE_APPEND_FLUSH") else None,
            liveness_timeout=_f("INTERFERON_LIVENESS_TIMEOUT",15), self_terminate=_b("INTERFERON_SELF_TERMINATE",False),
            recovering_grace_seconds=_f("INTERFERON_RECOVERING_GRACE_SECONDS",10),
            docker_socket=os.environ.get("INTERFERON_DOCKER_SOCKET","/var/run/docker.sock"))
        cfg.validate(); return cfg
    def validate(self):
        if self.transport not in ("sse","redis","socket"): raise ValueError(f"INTERFERON_TRANSPORT must be sse|redis|socket, got {self.transport!r}")
        if self.transport=="redis" and not self.redis_url: raise ValueError("INTERFERON_REDIS_URL is required when transport=redis")
        if self.backpressure_policy not in ("drop","block"): raise ValueError("INTERFERON_BACKPRESSURE_POLICY must be drop|block")
        if self.failure_mode not in ("freeze","healthy","degraded"): raise ValueError("INTERFERON_FAILURE_MODE must be freeze|healthy|degraded")
        if self.state_append and self.state_backend!="sqlite": raise ValueError("append mode requires sqlite backend")
        if self.state_append and self.state_append_flush is None: raise ValueError("INTERFERON_STATE_APPEND_FLUSH is required when append mode is enabled")
