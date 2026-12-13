"""Public SDK surface for Interferon receptors and signal emission (§7.8)."""
from __future__ import annotations
import os
from importlib.metadata import PackageNotFoundError, version as _v
try:
    __version__=_v('interferon-sdk')
except PackageNotFoundError:
    __version__='0.1.0'
from interferon.receptor.receptor import Receptor, WatcherSilentError
from interferon.receptor.receptor_sync import SyncReceptor
from interferon.signals.schema import Signal, SignalPriority

async def emit(signal_type: str, *, priority: SignalPriority|str=SignalPriority.WARNING, reason: str|None=None,
               metadata: dict|None=None, ttl: float|None=None, container: str="__programmatic__",
               host: str|None=None, port: int|None=None, auth_token: str|None=None,
               project_id: str|None=None) -> Signal:
    """Validate + POST a programmatic signal to the watcher (cascade-gated there)."""
    sig=Signal.create(type=signal_type, container=container, priority=priority, reason=reason,
                      metadata=metadata or {}, ttl=ttl, project_signature=project_id)
    if host is None and not os.environ.get("INTERFERON_HOST"): raise ValueError("emit() needs a watcher host: pass host= or set INTERFERON_HOST")
    r=Receptor(host=host or os.environ.get("INTERFERON_HOST","interferon"), port=port or int(os.environ.get("INTERFERON_PORT","8765")),
               auth_token=auth_token or os.environ.get("INTERFERON_AUTH_TOKEN"), project_id=project_id)
    await r.emit(signal_type, priority=sig.priority, reason=reason, metadata=metadata or {}, ttl=ttl, container=container)
    return sig

__all__=["__version__","Receptor","SyncReceptor","Signal","SignalPriority","WatcherSilentError","emit"]
