Interferon
==========

Interferon is a watcher and a Python SDK for Docker stacks. The watcher observes container lifecycle events. It converts each event into a typed signal (`db_down`, then `db_recovering`, then `db_healthy`) and broadcasts the signal over SSE (the default; zero dependencies), Redis, or a Unix socket. Application containers subscribe with the SDK or with plain HTTP. Interferon signals only; it never orchestrates containers.

Blog post: https://blog.emiliano-go.com/works/interferon_project/

Quick start (Docker Compose)
----------------------------

```yaml
services:
  interferon:
    image: ghcr.io/emiliano-go/interferon:1.0.0
    restart: unless-stopped
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock:ro
      - interferon-state:/data
    environment:
      INTERFERON_STATE_BACKEND: sqlite
      INTERFERON_STATE_PATH: /data/interferon.db
  api:
    labels: {interferon.role: api}
    depends_on: [interferon]
volumes: {interferon-state: {}}
```
See [examples/docker-compose.yml](examples/docker-compose.yml), plus Redis and socket variants in `examples/`.

SDK
---

```bash
pip install interferon-sdk          # SSE only, zero extra deps
pip install interferon-sdk[redis]   # Redis transport
pip install interferon-sdk[all]
```

```python
from interferon import Receptor

receptor = Receptor(host="interferon", port=8765, transport="sse", prime_on_connect=True)

@receptor.on("db_down")
async def on_db_down(signal):
    app_state.db_mode = "read_only"

@receptor.on("db_healthy")
async def on_db_healthy(signal):
    app_state.db_mode = "normal"

await receptor.start()   # runs the stream loop; use asyncio.create_task(receptor.start()) to run alongside other work
```

Programmatic emission (with TTL renewal/expiry recovery) and a sync receptor (`SyncReceptor`) are included. Non-Python containers: `GET /state` to prime, then `GET /signals?types=db_*` as an SSE stream (see *Non-Python protocol* below).

Signals
-------

Every signal is a JSON object (stable within a major version):

```json
{
  "type": "db_degraded", "container": "myapp-db-1", "timestamp": 1719400000.0,
  "priority": "warning", "reason": "replica_lag",
  "metadata": {"lag_ms": 2400}, "ttl": 30.0, "expires_at": 1719400030.0,
  "exit_code": null, "image": "postgres:15", "docker_event_id": "a1b2c3d4",
  "project_signature": "myapp", "container_labels": {}
}
```

Priorities: `critical` (bypasses debounce/refractory, never dropped under backpressure), `warning`, `info` (dropped first under backpressure).

Built-in Docker-event mapping: `die` exit 0 → `container_stopped` (info), exit 1 → `container_error` (warning), exit 78 → `config_bad` (critical), exit 137 → `container_killed` (critical), `oom` → `oom_killed` (critical), `stop` → `container_stopped`, `restart` → `container_restarted`, `kill` → `container_killed`.

Role-aware signals via the `interferon.role` label: `database` → `db_down`/`db_oom`/`db_recovering`, `api` → `api_down`/`api_oom`/`api_recovering`, `worker`/`cache`/`frontend` → `<role>_down` (warning). Any other role value `<r>` maps `die` → `<r>_down`. Custom containers can override any event with `interferon.signals.<event>` (and `.reason`) labels, which win over role and built-in mapping.

Per-container state machine: `UNKNOWN → HEALTHY → DOWN/DEGRADED → RECOVERING → HEALTHY`, `HEALTHY → STOPPED` on exit 0. Transitions emit `<role>_down`, `<role>_recovering`, `<role>_healthy`, so subscribers hear both the alarm and the all-clear. Replica sets (same `com.docker.compose.service`, >1 container) emit one aggregate signal instead of per-container ones: all healthy → `<role>_healthy`, some down → `<role>_degraded` with `reason="partial_failure"` and `{healthy_replicas, total_replicas}` metadata, all down → `<role>_down`.

Every signal passes a gate pipeline before publication: schema validation → debounce (condition must persist `INTERFERON_DEBOUNCE_SECONDS`; cancelled if it clears) → refractory (same type+reason suppressed for `INTERFERON_REFRACTORY_SECONDS`) → cascade breaker (more than `INTERFERON_CASCADE_LIMIT` signals from one container per window are suppressed, with one `interferon_cascade_suppressed` notice). `critical` bypasses debounce and refractory; `*_down` signals are never cascade-suppressed. Programmatic emissions bypass debounce and refractory but remain cascade-gated.

TTL signals expire at `timestamp + ttl`. Re-emitting the same type+reason renews. On expiry the watcher emits `<type>_expired` (info); this is the recovery path for programmatic degradation. Receptors discard expired signals before dispatch by default (`discard_expired=False` to override).

Transports
----------

Exactly one transport is active, chosen explicitly (no auto-detection):

- **SSE** (default, zero dependencies): `GET /signals` with optional `types` (glob, comma-separated), `priority`, `project_id`, `reason` filters, all AND-ed. Wire format `data: <json>\n\n`.
- **Redis** (`INTERFERON_TRANSPORT=redis`, `INTERFERON_REDIS_URL` required): publishes to `interferon:<project>` and `interferon:<project>:<priority>`. `/signals` returns 503. Shipped watcher image includes the client; SDK needs the `[redis]` extra.
- **Socket** (`INTERFERON_TRANSPORT=socket`, `INTERFERON_SOCKET_PATH`): NDJSON lines over a Unix socket shared with subscribers via a volume. `/signals` returns 503.

SDK reference
-------------

- `Receptor(host, port, transport="sse"|"redis"|"socket", project_id, auth_token, failure_mode="freeze"|"healthy"|"degraded", prime_on_connect=True, discard_expired=True, redis_url, socket_path, heartbeat_interval=5.0)` (unknown transport or missing required transport argument raises `ValueError` immediately.)
- Matching: `@receptor.on("db_*")`, `@receptor.on("db_degraded", reason="replica_lag")`, `@receptor.on(role="database")`, `@receptor.on("*", priority="critical")`. Handlers are awaited in registration order; a failing handler is logged and skipped.
- Priming: with `prime_on_connect=True` the receptor fetches `/state` before streaming (and re-primes on reconnect and on heartbeat while unprimed), so a restarted service immediately knows a database is already down. Manual: `await receptor.fetch_state()`.
- State cache: `receptor.state("myapp-db-1")` → `{"state": "DOWN", "since": ..., "last_signal": "db_down", ...}` or `None`; `receptor.all_states()`.
- Watcher silence: no heartbeat for `2 × heartbeat_interval` invokes the failure mode on the cache (`freeze` holds state, `healthy`/`degraded` overwrite) and any `@receptor.on_watcher_silent` handlers. Recovery re-primes automatically.
- `SyncReceptor` mirrors the async API with plain handlers, running the stream on a daemon thread (`start()` returns the thread).
- Emission: `await emit("api_overloaded", priority="warning", reason="queue_depth_exceeded", metadata={...}, ttl=60)` (or `await receptor.emit(...)`). Needs a watcher host via `host=` or `INTERFERON_HOST`; missing host raises instead of silently no-op'ing. Signals are validated client-side before sending; malformed incoming frames are logged and discarded.

Non-Python protocol (8 steps)
-----------------------------

1. `GET http://interferon:8765/state` on startup to prime local state.
2. `GET http://interferon:8765/signals` with filter params and `Accept: text/event-stream`.
3. Keep the connection open.
4. Parse `data:` lines; JSON-parse the payload.
5. Check `project_signature` if filtering is required.
6. Discard if `expires_at` is set and past.
7. Track `heartbeat` timestamps; apply your failure mode if silent for 2× the heartbeat interval.
8. Reconnect with exponential backoff on loss; re-prime from `/state`.

Endpoints
---------

- `GET /signals`: SSE stream (503 when SSE is not the active transport).
- `GET /health`: liveness-aware; 200 only if the event loop ticked within `INTERFERON_LIVENESS_TIMEOUT`, else 503 `{"status": "unhealthy", "reason": "event_loop_stale"}`.
- `GET /status`: subscriber count, buffer size, last tick, last 10 signals.
- `GET /state`: per-container snapshot keyed by name (and container ID), plus derived per-service health.
- `GET /metrics`: Prometheus text; `interferon_signals_emitted_total{type,priority,project}`, `..._dropped_total{reason,priority}`, `..._debounced_total{type}`, `..._debounce_pending{type}`, `interferon_refractory_suppressed_total{type}`, `interferon_cascade_suppressed_total{container}`, `interferon_ttl_expirations_total{type}`, `interferon_ttl_renewals_total{type}`, `interferon_state_transitions_total{container,from_state,to_state}`, `interferon_state_rows{origin}`, `interferon_state_store_writes_total{result}`, `interferon_state_log_rows`, `interferon_state_log_flushed_total`, `interferon_subscriber_count`, `interferon_heartbeat_timestamp`, `interferon_event_loop_last_tick`, `interferon_subtask_restarts_total{subtask}`, `interferon_docker_reconnects_total`.
- `POST /emit`: programmatic signal ingestion (same payload as the wire format).

All endpoints require `Authorization: Bearer <token>` when `INTERFERON_AUTH_TOKEN` is set.

Configuration (watcher)
-----------------------

| Variable | Default | Description |
|---|---|---|
| `INTERFERON_PORT` | 8765 | HTTP/SSE server port |
| `INTERFERON_TRANSPORT` | `sse` | `sse` \| `redis` \| `socket` (explicit, no auto-detection) |
| `INTERFERON_REDIS_URL` | (none) | Required when transport is `redis` |
| `INTERFERON_SOCKET_PATH` | `/tmp/interferon.sock` | Unix socket path (socket transport) |
| `INTERFERON_DEBOUNCE_SECONDS` | 5 | Condition must persist this long before firing (critical bypasses) |
| `INTERFERON_REFRACTORY_SECONDS` | 10 | Same type+reason suppressed for this long (critical/TTL renewals bypass) |
| `INTERFERON_CASCADE_LIMIT` | 5 | Max signals per container per window before suppression |
| `INTERFERON_CASCADE_WINDOW_SECONDS` | 30 | Cascade window |
| `INTERFERON_REPLICA_AGGREGATION` | true | Aggregate replica sets into single signals |
| `INTERFERON_HEARTBEAT_INTERVAL` | 5 | Seconds between heartbeat signals |
| `INTERFERON_RECONCILE_WINDOW` | 300 | Seconds of Docker history replayed on startup |
| `INTERFERON_PROJECT_ID` | auto-detect | Project signature; defaults to `com.docker.compose.project` |
| `INTERFERON_AUTH_TOKEN` | (none) | Bearer token for all HTTP endpoints |
| `INTERFERON_MAX_BUFFER_SIZE` | 1000 | Per-subscriber bounded buffer |
| `INTERFERON_BACKPRESSURE_POLICY` | `drop` | `drop` (info, then warning) or `block`; critical is never dropped |
| `INTERFERON_FAILURE_MODE` | `freeze` | Receptor default on watcher silence |
| `INTERFERON_STATE_BACKEND` | `sqlite` | `sqlite` (persistent) or `memory`; sqlite falls back to memory if unwritable |
| `INTERFERON_STATE_PATH` | `/data/interferon.db` | SQLite path |
| `INTERFERON_STATE_APPEND` | false | Enable `state_log` audit table (sqlite only) |
| `INTERFERON_STATE_APPEND_FLUSH` | (none) | Retention seconds for the log; **required** when append is on (watcher refuses to start otherwise) |
| `INTERFERON_LIVENESS_TIMEOUT` | 15 | Seconds without a tick before `/health` reports unhealthy |
| `INTERFERON_SELF_TERMINATE` | false | Exit the process when liveness fails (separate timer thread), letting `restart: unless-stopped` recover it |
| `INTERFERON_LOG_LEVEL` | `INFO` | Log verbosity |

State store: one row per container in SQLite (`state` table), updated in place; lifecycle rows are rebuilt from Docker on restart, programmatic rows (state Docker cannot see) survive only here, which is why the store exists. Append mode adds a `state_log` transition table pruned by the mandatory flush window. With the memory backend, programmatic state is lost on restart.

Durability
----------

Crash-only design: all durable state lives in the store, every boot runs full reconciliation (load store → inspect overwrites lifecycle rows only → event-history replay → re-emit non-healthy current signals), and subtasks (`docker_event_loop`, `heartbeat_timer`, `ttl_registry`, `debounce_scheduler`, `tick`, `append_flush`) are supervised individually with restart metrics. Each Docker event is processed in isolation. For hangs (which supervision cannot see), pick one: `INTERFERON_SELF_TERMINATE=true` with `restart: unless-stopped`, or the optional `interferon-watchdog` sidecar (polls `/health`, `docker restart`s after `WATCHDOG_FAILURES` consecutive failures, `WATCHDOG_COOLDOWN` between restarts; needs read-write Docker socket).

Failure behaviour
-----------------

Nothing fails silently. The degradation ladder, from smallest to largest failure:

- A failing signal handler is logged (with traceback) and skipped; other handlers still run.
- A malformed signal frame is logged and discarded; the stream continues.
- A bad Docker event is logged and skipped; the event loop continues.
- A failed state-store write is logged; the signal is still published.
- A failed transport publish is logged; in-process (SSE) subscribers still receive the signal.
- A crashed subtask is logged, counted in `interferon_subtask_restarts_total{subtask}`, and restarted with backoff; other subtasks are unaffected.
- A dropped Docker stream increments `interferon_docker_reconnects_total`, re-reconciles on reconnect, and resumes.
- A wedged event loop fails `/health` (503); self-terminate or the watchdog then restarts the watcher.
- Client disconnects and connection-close errors are logged at debug level, not swallowed.

Receptors degrade the same way: a dropped stream is logged and reconnected with backoff, a failed re-prime is logged and retried on the next heartbeat, and watcher silence is logged before the configured failure mode is applied.

Security notes: mount the Docker socket read-only except for the watchdog; set `INTERFERON_AUTH_TOKEN` on any network-exposed deployment; project isolation is by signature, not authentication.

Development
-----------

```bash
uv sync --dev --group watcher
uv run pytest
uv run python -m interferon.watcher.main   # watcher (needs Docker socket for events)
curl -N "http://localhost:8765/signals?types=db_*"
docker run -d --name demo-db --label interferon.role=database nginx && docker kill demo-db
```

Versioning: all publish targets (`interferon-sdk` PyPI, `interferon` and `interferon-watchdog` GHCR) share one version tag (`v1.0.0`). The signal JSON schema is additive-only within a major version; the SSE wire format (`data: <json>\n\n`) is permanent.
