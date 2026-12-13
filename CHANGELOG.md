# Changelog

## 0.1.0 — 12/12/2026
- Full v1 scope from spec v6: watcher (SSE/Redis/Socket), state machine + recovery signals, replica aggregation, debounce/refractory/cascade gate, TTL registry + `_expired`, sqlite/memory state store with append log, origin-aware reconciliation, liveness-aware `/health` + self-terminate, supervised subtasks, Prometheus `/metrics`, bearer auth, priority backpressure.
- SDK: async + sync receptors, state priming/cache, failure modes, programmatic `emit()`.
- Optional `interferon-watchdog` sidecar.
