# Changelog

## 1.0.0 — 13/12/2026

- Full v1 scope (spec §12): watcher with SSE/Redis/socket transports, enriched signal model, priorities with priority-aware backpressure, per-container state machine, recovery signals, replica-aware aggregation, debounce, cascade breaker, refractory period, TTL registry with `_expired` signals, subscription filtering, pluggable sqlite/memory store with fallback, origin-aware reconciliation, `/state` with service health, liveness-aware `/health`, heartbeat, durability contract, watchdog sidecar, receptor failure modes, state priming and cache, Prometheus metrics, bearer auth, async/sync SDK, project isolation.
- Fixes from live testing: boot-event replay race, `db_down` cascade suppression, Redis double-delivery dedup, redis client shipped in watcher image, inspect `Name` reconciliation, priming retry and chunked-read truncation, malformed-frame logging.

## 0.1.0 — 12/12/2026
- Full v1 scope from spec v6: watcher (SSE/Redis/Socket), state machine + recovery signals, replica aggregation, debounce/refractory/cascade gate, TTL registry + `_expired`, sqlite/memory state store with append log, origin-aware reconciliation, liveness-aware `/health` + self-terminate, supervised subtasks, Prometheus `/metrics`, bearer auth, priority backpressure.
- SDK: async + sync receptors, state priming/cache, failure modes, programmatic `emit()`.
- Optional `interferon-watchdog` sidecar.
