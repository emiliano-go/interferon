"""Production hardening: body size limit and bearer auth on the watcher HTTP API."""
import asyncio
import pytest
from interferon.watcher.app import WatcherApp
from interferon.watcher.config import WatcherConfig
from interferon.watcher.main import MAX_BODY_BYTES, WatcherServer


async def _request(port, method, path, body=b"", headers=None):
    hdrs = dict(headers or {})
    hdrs["Content-Length"] = str(len(body))
    hdrs["Connection"] = "close"
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        lines = [f"{method} {path} HTTP/1.1", *[f"{k}: {v}" for k, v in hdrs.items()], "", ""]
        writer.write("\r\n".join(lines).encode() + body)
        await writer.drain()
        status_line = await asyncio.wait_for(reader.readline(), timeout=5)
        return int(status_line.split()[1])
    finally:
        writer.close()


@pytest.fixture()
async def authed_watcher():
    cfg = WatcherConfig(port=18767, state_backend="memory", auth_token="s3cret-token")
    srv = WatcherServer(WatcherApp(cfg))
    await srv.start()
    yield 18767
    await srv.stop()


@pytest.mark.asyncio
async def test_missing_and_wrong_token_rejected(authed_watcher):
    assert await _request(18767, "POST", "/emit", b"{}") == 401
    assert await _request(18767, "POST", "/emit", b"{}", {"Authorization": "Bearer wrong"}) == 401
    assert await _request(18767, "GET", "/health") == 401


@pytest.mark.asyncio
async def test_oversized_body_rejected_before_read(authed_watcher):
    body = b"x" * (MAX_BODY_BYTES + 1)
    assert await _request(18767, "POST", "/emit", body, {"Authorization": "Bearer s3cret-token"}) == 413


@pytest.mark.asyncio
async def test_valid_token_and_body_accepted(authed_watcher):
    body = b'{"type":"db_down","container":"api-1","reason":"oom"}'
    assert await _request(18767, "POST", "/emit", body, {"Authorization": "Bearer s3cret-token"}) == 200
    assert await _request(18767, "GET", "/health", headers={"Authorization": "Bearer s3cret-token"}) == 200
