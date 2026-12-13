Interferon
==========

Container-native immune signaling for Docker stacks. When a container dies, the rest of the fleet responds — and hears the all-clear when it recovers.

Interferon is a Docker sidecar watcher plus a Python SDK. The watcher observes Docker lifecycle events, converts them into typed signals (`db_down` → `db_recovering` → `db_healthy`), and broadcasts them over SSE (default, zero dependencies), Redis, or a Unix socket. Application containers subscribe with the SDK or plain HTTP — it signals; it never orchestrates your containers.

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
See [examples/docker-compose.yml](examples/docker-compose.yml).

SDK
---

```bash
pip install interferon-sdk          # SSE only, zero extra deps
pip install interferon-sdk[redis]   # Redis transport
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

await receptor.start()
```

Programmatic emission (with TTL renewal/expiry recovery) and a sync receptor (`SyncReceptor`) are included. Non-Python containers: `GET /state` to prime, then `GET /signals?types=db_*` as an SSE stream — see the spec for the 8-step protocol.

Configuration highlights: `INTERFERON_TRANSPORT` (sse|redis|socket), `INTERFERON_DEBOUNCE_SECONDS=5`, `INTERFERON_REFRACTORY_SECONDS=10`, `INTERFERON_CASCADE_LIMIT=5`, `INTERFERON_STATE_BACKEND=sqlite|memory`, `INTERFERON_STATE_APPEND` + mandatory `INTERFERON_STATE_APPEND_FLUSH`, `INTERFERON_AUTH_TOKEN`, `INTERFERON_SELF_TERMINATE`. Full table: spec §5.2.

Endpoints: `/signals` (SSE), `/health` (liveness-aware, 503 when stale), `/status`, `/state`, `/metrics` (Prometheus), `POST /emit`.

Durability: crash-only design, supervised subtasks, per-event isolation, Docker-stream reconnect with re-reconciliation, durable SQLite state (incl. programmatic state Docker cannot see), self-terminate or the optional `interferon-watchdog` sidecar for hang recovery.

Development
-----------

```bash
uv sync --dev --group watcher
uv run pytest
uv run python -m interferon.watcher.main   # watcher (needs Docker socket for events)
curl -N "http://localhost:8765/signals?types=db_*"
docker run -d --name demo-db -e X=1 nginx && docker kill demo-db
```

Publish targets share one version tag (`v1.0.0`): PyPI `interferon-sdk`, GHCR `interferon`, GHCR `interferon-watchdog`.
