"""SSE client (zero-dep, asyncio) + server-side hub/filtering helpers."""
from __future__ import annotations
import asyncio, fnmatch, json
from collections.abc import AsyncIterator
from typing import Any
from interferon.signals.schema import Signal
from interferon.log import get_logger
logger=get_logger(__name__)

def matches_filters(sig: Signal, *, types: str|None=None, priority: str|None=None, project_id: str|None=None, reason: str|None=None) -> bool:
    if types and not any(fnmatch.fnmatch(sig.type, p.strip()) for p in types.split(",") if p.strip()): return False
    if priority and sig.priority.value not in {p.strip().lower() for p in priority.split(",") if p.strip()}: return False
    if project_id and sig.project_signature!=project_id: return False
    if reason and sig.reason!=reason: return False
    return True

def encode_sse(sig: Signal) -> bytes:
    return f"data: {json.dumps(sig.to_dict())}\n\n".encode()

async def connect_sse(*, host: str, port: int, path: str="/signals", params: dict[str,Any]|None=None, headers: dict[str,str]|None=None) -> AsyncIterator[Signal]:
    qs="".join(f"&{k}={v}" for k,v in (params or {}).items())
    sep="?" if "?" not in path else "&"
    url_path=f"{path}{sep}{qs[1:]}" if qs else path
    reader,writer=await asyncio.open_connection(host,port)
    hdrs={"Accept":"text/event-stream","Connection":"close", **(headers or {})}
    req=f"GET {url_path} HTTP/1.1\r\nHost: {host}:{port}\r\n" + "".join(f"{k}: {v}\r\n" for k,v in hdrs.items()) + "\r\n"
    writer.write(req.encode()); await writer.drain()
    # consume headers
    try:
        while True:
            line=await asyncio.wait_for(reader.readline(), timeout=30)
            if line in (b"\r\n",b"\n",b""): break
            if line.lower().startswith(b"http/") and b"200" not in line:
                writer.close(); raise ConnectionError(f"SSE connect failed: {line.decode(errors='replace').strip()}")
    except ConnectionError: raise
    except Exception: logger.warning('SSE response headers incomplete or timed out; attempting to read body anyway', exc_info=True)
    buf=b""
    try:
        while True:
            chunk=await reader.read(65536)
            if not chunk: break
            buf+=chunk
            while b"\n\n" in buf:
                frame,buf=buf.split(b"\n\n",1)
                for ln in frame.decode(errors="replace").splitlines():
                    if ln.startswith("data:"):
                        try: yield Signal.from_dict(json.loads(ln[5:].strip()))
                        except Exception: logger.warning('discarding malformed signal frame', exc_info=True); continue
    finally:
        try: writer.close()
        except Exception: logger.debug('error closing SSE connection', exc_info=True)
