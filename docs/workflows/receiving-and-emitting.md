# Receiving and emitting

## Receive signals in Python

```python
from interferon import Receptor

receptor = Receptor(host="interferon", port=8765, transport="sse", prime_on_connect=True)

@receptor.on("db_down")
async def on_db_down(signal):
    app_state.db_mode = "read_only"

@receptor.on("db_healthy")
async def on_db_healthy(signal):
    app_state.db_mode = "normal"

await receptor.start()
```

Matching forms:

- `@receptor.on("db_*")` glob pattern
- `@receptor.on("db_degraded", reason="replica_lag")` with reason
- `@receptor.on(role="database")` by role label
- `@receptor.on("*", priority="critical")` all critical signals

Handlers are awaited in registration order. A failing handler is logged with its traceback and skipped. Other handlers still run.

## Prime on connect

With `prime_on_connect=True` (default) the receptor fetches `GET /state` before streaming, and re-primes on reconnect and on heartbeat while unprimed. A restarted service therefore learns immediately if a database is already down. Manual priming is available with `await receptor.fetch_state()`.

State cache access:

```python
receptor.state("myapp-db-1")   # {"state": "DOWN", "since": ..., "last_signal": "db_down", ...} or None
receptor.all_states()
```

## Handle watcher silence

Set the failure mode explicitly if holding last state is wrong for your service:

```python
receptor = Receptor(host="interferon", failure_mode="degraded")

@receptor.on_watcher_silent
async def on_silent():
    metrics.watcher_silent.set(1)
```

## Synchronous receptor

`SyncReceptor` mirrors the async API with plain handlers and runs the stream on a daemon thread. `start()` returns the thread.

## Emit programmatic signals

```python
from interferon import emit

await emit("api_overloaded", priority="warning", reason="queue_depth_exceeded",
           metadata={"queue_depth": 900}, ttl=60)
```

Or through a receptor: `await receptor.emit(...)`.

Requirements and behaviour:

- A watcher host is required, via `host=` or `INTERFERON_HOST`. Missing host raises `ValueError`. It does not silently no-op.
- Signals are validated on the client before sending.
- Emissions bypass debounce and refractory. They remain cascade-gated.
- With `ttl`, re-emitting the same type and reason renews the signal. On expiry the watcher emits `api_overloaded_expired` (info), which is the recovery path.

## Protect a database dependency

```python
@receptor.on("db_down", "db_degraded")
async def on_db_problem(signal):
    pool.read_only = True
    pool.max_connections = 2

@receptor.on("db_healthy")
async def on_db_ok(signal):
    pool.read_only = False
    pool.max_connections = 20
```

Down signals keep firing on transitions. If your handler needs periodic re-evaluation while down, use TTL renewal on the emitting side or your own timer. Interferon does not repeat a signal on a schedule.

## Speak the protocol without the SDK

1. `GET http://interferon:8765/state` on startup to prime local state.
2. `GET http://interferon:8765/signals` with filter params and `Accept: text/event-stream`.
3. Keep the connection open.
4. Parse `data:` lines. JSON-parse the payload.
5. Check `project_signature` if filtering by project.
6. Discard the signal if `expires_at` is set and in the past.
7. Track `heartbeat` timestamps. Apply your failure mode if silent for twice the heartbeat interval.
8. Reconnect with exponential backoff on loss. Re-prime from `/state`.

Filters on `/signals`: `types` (glob, comma-separated), `priority`, `project_id`, `reason`. All present filters are AND-ed. Wire format is `data: <json>` followed by a blank line.

## Choose a transport

Exactly one transport is active, chosen explicitly. There is no auto-detection.

- **SSE** (default): zero dependencies. `GET /signals` streams Server-Sent Events. `/signals` returns 503 when SSE is not the active transport.
- **Redis** (`INTERFERON_TRANSPORT=redis`, `INTERFERON_REDIS_URL` required): publishes to `interferon:<project>` and `interferon:<project>:<priority>`. The watcher image includes the client. The SDK needs the `[redis]` extra.
- **Socket** (`INTERFERON_TRANSPORT=socket`, `INTERFERON_SOCKET_PATH`): NDJSON lines over a Unix socket shared with subscribers through a volume.
