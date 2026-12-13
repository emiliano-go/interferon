"""Replica aggregation (§4.7): pure function over per-container states."""
def aggregate(healthy: int, total: int) -> tuple[str,str,dict] | None:
    """Returns (suffix, priority_name, metadata) or None if unknown."""
    if total<=0: return None
    meta={"healthy_replicas":healthy,"total_replicas":total}
    if healthy==total: return ("healthy","info",meta)
    if healthy==0: return ("down","critical",meta)
    return ("degraded","warning",{**meta,"reason":"partial_failure"})
def aggregate_signal(role_prefix: str, healthy: int, total: int):
    r=aggregate(healthy,total)
    if r is None: return None
    suffix,prio,meta=r; reason=meta.pop("reason",None) if suffix=="degraded" else None
    return (f"{role_prefix}_{suffix}", prio, reason, meta)
