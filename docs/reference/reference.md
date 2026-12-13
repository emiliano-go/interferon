# Reference

## HTTP endpoints

| Endpoint | Behaviour |
|---|---|
| `GET /signals` | SSE stream. Filters: `types` (glob, comma-separated), `priority`, `project_id`, `reason`, AND-ed. Returns 503 when SSE is not the active transport. |
| `GET /health` | 200 only if the event loop ticked within `INTERFERON_LIVENESS_TIMEOUT`. Otherwise 503 with `{"status": "unhealthy", "reason": "event_loop_stale"}`. |
| `GET /status` | Subscriber count, buffer size, last tick, last 10 signals. |
| `GET /state` | Per-container snapshot keyed by name and container ID, plus derived per-service health. |
| `GET /metrics` | Prometheus text exposition. Metric names below. |
| `POST /emit` | Programmatic signal ingestion. Same payload shape as the wire format. |

All endpoints require `Authorization: Bearer <token>` when `INTERFERON_AUTH_TOKEN` is set.

## Metrics

- `interferon_signals_emitted_total{type,priority,project}`
- `interferon_signals_dropped_total{reason,priority}`
- `interferon_signals_debounced_total{type}`, `interferon_debounce_pending{type}`
- `interferon_refractory_suppressed_total{type}`
- `interferon_cascade_suppressed_total{container}`
- `interferon_ttl_expirations_total{type}`, `interferon_ttl_renewals_total{type}`
- `interferon_state_transitions_total{container,from_state,to_state}`
- `interferon_state_rows{origin}`, `interferon_state_store_writes_total{result}`
- `interferon_state_log_rows`, `interferon_state_log_flushed_total`
- `interferon_subscriber_count`, `interferon_heartbeat_timestamp`, `interferon_event_loop_last_tick`
- `interferon_subtask_restarts_total{subtask}`, `interferon_docker_reconnects_total`

## Watcher configuration

| Variable | Default | Description |
|---|---|---|
| `INTERFERON_PORT` | 8765 | HTTP/SSE server port |
| `INTERFERON_TRANSPORT` | `sse` | `sse`, `redis` or `socket`. Explicit, no auto-detection. |
| `INTERFERON_REDIS_URL` | none | Required when transport is `redis`. |
| `INTERFERON_SOCKET_PATH` | `/tmp/interferon.sock` | Unix socket path for socket transport. |
| `INTERFERON_DEBOUNCE_SECONDS` | 5 | Condition must persist this long before firing. Critical bypasses. |
| `INTERFERON_REFRACTORY_SECONDS` | 10 | Same type+reason suppressed for this long. Critical bypasses. |
| `INTERFERON_CASCADE_LIMIT` | 5 | Max signals per container per window before suppression. |
| `INTERFERON_CASCADE_WINDOW_SECONDS` | 30 | Cascade window in seconds. |
| `INTERFERON_REPLICA_AGGREGATION` | true | Aggregate replica sets into single signals. |
| `INTERFERON_HEARTBEAT_INTERVAL` | 5 | Seconds between heartbeat signals. |
| `INTERFERON_RECONCILE_WINDOW` | 300 | Seconds of Docker history replayed on startup. |
| `INTERFERON_PROJECT_ID` | auto-detect | Project signature. Defaults to `com.docker.compose.project`. |
| `INTERFERON_AUTH_TOKEN` | none | Bearer token for all HTTP endpoints. |
| `INTERFERON_MAX_BUFFER_SIZE` | 1000 | Per-subscriber bounded buffer. |
| `INTERFERON_BACKPRESSURE_POLICY` | `drop` | `drop` (info, then warning) or `block`. Critical is never dropped. |
| `INTERFERON_FAILURE_MODE` | `freeze` | Receptor default on watcher silence: `freeze`, `healthy` or `degraded`. |
| `INTERFERON_STATE_BACKEND` | `sqlite` | `sqlite` (persistent) or `memory`. SQLite falls back to memory if unwritable. |
| `INTERFERON_STATE_PATH` | `/data/interferon.db` | SQLite path. |
| `INTERFERON_STATE_APPEND` | false | Enable `state_log` audit table. SQLite only. |
| `INTERFERON_STATE_APPEND_FLUSH` | none | Retention seconds for the log. Required when append is on. The watcher refuses to start without it. |
| `INTERFERON_LIVENESS_TIMEOUT` | 15 | Seconds without a tick before `/health` reports unhealthy. |
| `INTERFERON_SELF_TERMINATE` | false | Exit the process when liveness fails, letting `restart: unless-stopped` recover it. |
| `INTERFERON_RECOVERING_GRACE_SECONDS` | 10 | Grace period in recovering state. |
| `INTERFERON_DOCKER_SOCKET` | `/var/run/docker.sock` | Docker socket path. |
| `INTERFERON_LOG_LEVEL` | `INFO` | Log verbosity. |

Invalid combinations fail at startup: unknown transport, redis transport without URL, unknown backpressure policy, unknown failure mode, append mode without sqlite, append mode without a flush window.

## SDK API

- `Receptor(host, port=8765, transport="sse", project_id=None, auth_token=None, failure_mode="freeze", prime_on_connect=True, discard_expired=True, redis_url=None, socket_path=None, heartbeat_interval=5.0)`. Unknown transport or a missing required transport argument raises `ValueError` immediately.
- `@receptor.on(pattern, reason=None, priority=None, role=None)` registers a handler.
- `@receptor.on_watcher_silent` registers a watcher-silence handler.
- `await receptor.start()` runs the stream loop.
- `await receptor.fetch_state()` primes state manually.
- `receptor.state(container)` and `receptor.all_states()` read the local cache.
- `await receptor.emit(...)` emits a programmatic signal.
- `SyncReceptor` mirrors the async API with plain handlers on a daemon thread.
- `await emit(type, priority=..., reason=..., metadata=..., ttl=..., container=..., host=..., port=..., auth_token=..., project_id=...)` module-level emission.
- `Signal.create(**kwargs)`, `Signal.from_dict(data)`, `signal.validate()`, `signal.to_dict()`, `signal.is_expired(now=None)`.

## Signal schema

`type`, `container`, `timestamp` are required at construction through `Signal` dataclass fields with defaults for the rest. Validation rules and priorities are in [Signals and gates](../concepts/signals-and-gates.md).

## Rust core

`crates/interferon-core` provides `interferon._core.validate` and `interferon._core.to_dict`. The Python module imports it optionally; when the extension is absent the pure-Python implementations in `src/interferon/signals/schema.py` run with identical error messages. See [Performance and memory](../operations/performance-and-memory.md).
