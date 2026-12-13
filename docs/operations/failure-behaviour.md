# Failure behaviour

Interferon has three failure surfaces: the watcher, the transport between watcher and receptor, and the receptor-side cache. Each has an explicit mode. Nothing fails silently: errors are logged, and invalid configuration raises at startup.

## Watcher

Invalid configuration raises `ValueError` at startup. Examples: an unknown `INTERFERON_TRANSPORT`, `transport=redis` without `INTERFERON_REDIS_URL`, an unknown backpressure policy, an unknown failure mode, or append state mode without the sqlite backend and a flush interval.

If the sqlite state store is unavailable, the watcher logs a warning and falls back to the in-memory store. State is then lost on restart. The fallback is visible in the log at startup.

If `INTERFERON_SELF_TERMINATE` is true, a background thread checks liveness every second. When the watcher loop has not ticked for longer than `INTERFERON_LIVENESS_TIMEOUT` (default 15 seconds), the process logs an error and exits with code 1, so a supervisor such as Docker `restart: unless-stopped` restarts it. When self-termination is disabled (the default), a stale loop keeps the process alive and the staleness is reported on the health endpoint instead.

## Transport loss (receptor side)

When a receptor loses its connection to the watcher, it marks itself silent and applies its failure mode to the last-known-state cache (`src/interferon/receptor/state_cache.py`):

| Mode | Value | Effect on cached state |
|---|---|---|
| `freeze` (default) | watcher `INTERFERON_FAILURE_MODE=freeze`, receptor `failure_mode="freeze"` | Cached states are left unchanged. A container that was `DOWN` stays `DOWN`. |
| `healthy` | `healthy` | Every cached container is marked `HEALTHY`. |
| `degraded` | `degraded` | Every cached container is marked `DEGRADED`. |

`freeze` is the safe default for a database role: a lost transport does not turn a known outage into a false healthy signal. `healthy` suits stateless roles where a false healthy is cheaper than a false outage. Pick per receptor, not per fleet.

On reconnect, `prime_on_connect` (default true) replays current watcher state, so the cache converges to watcher truth regardless of the failure mode applied during the outage. Signals already expired at receipt are discarded when `discard_expired` is true (the default), so a reconnect does not replay stale faults.

## Backpressure

The watcher buffer is bounded by `INTERFERON_MAX_BUFFER_SIZE` (default 1000). Under `INTERFERON_BACKPRESSURE_POLICY=drop` (default), new signals are dropped when the buffer is full and the drop is logged. Under `block`, emission waits for buffer space. Dropping is preferred for monitoring traffic: a stale signal delivered late is worse than a dropped one, because the next state change or the periodic prime supersedes it.

## What is not handled

Interferon does not restart containers, fail over traffic, or page operators. It signals only. If the watcher itself is down, receptors freeze (or degrade, per mode) and the absence of new signals is the only indication. Run the watcher under a supervisor with a restart policy, and alert on the health endpoint going stale rather than on signal content.

## See also

- [Performance and memory](performance-and-memory.md) for footprint and the Rust hot path.
- [Reference](../reference/reference.md) for every configuration value.
