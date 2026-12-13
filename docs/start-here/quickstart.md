# Quickstart

## Run the watcher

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

Runnable variants live in `examples/`: `docker-compose.yml`, `docker-compose.redis.yml` and `docker-compose.socket.yml`. Exactly one transport is active, chosen by `INTERFERON_TRANSPORT`. There is no auto-detection.

## Subscribe with the SDK

```bash
pip install interferon-sdk          # SSE only, zero extra dependencies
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

`receptor.start()` runs the stream loop. Use `asyncio.create_task(receptor.start())` to run it alongside other work.

## Check the watcher

- `GET /health` returns 200 only while the event loop is ticking.
- `GET /status` reports subscriber count, buffer size and the last signals.
- `GET /state` shows the per-container snapshot a receptor primes from.

If `INTERFERON_AUTH_TOKEN` is set, every endpoint requires `Authorization: Bearer <token>`.
