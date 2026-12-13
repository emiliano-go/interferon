"""Redis transport (optional extra). Channels §6.2."""
from __future__ import annotations
import json, time
from interferon.signals.schema import Signal
def channel_for(project: str|None, sig: Signal) -> str:
    p=project or "default"; return f"interferon:{p}:{sig.priority.value}"
class RedisTransport:
    def __init__(self, redis_url: str, project: str|None=None, client=None):
        self.redis_url=redis_url; self.project=project; self._client=client
    async def _conn(self):
        if self._client is None:
            try: import redis.asyncio as aioredis
            except ImportError as e: raise ImportError("install interferon-sdk[redis] for the redis transport") from e
            self._client=aioredis.from_url(self.redis_url)
        return self._client
    async def publish(self, sig: Signal) -> None:
        c=await self._conn(); payload=json.dumps(sig.to_dict())
        await c.publish(channel_for(sig.project_signature or self.project, sig), payload)
        await c.publish(f"interferon:{sig.project_signature or self.project or 'default'}", payload)
    async def subscribe(self, patterns):
        c=await self._conn(); ps=c.pubsub(); await ps.psubscribe(*patterns)
        seen: dict[str,float]={}
        try:
            async for msg in ps.listen():
                if msg.get("type")=="pmessage":
                    raw=msg["data"].decode() if isinstance(msg["data"],bytes) else msg["data"]
                    now=time.time(); seen={k:v for k,v in seen.items() if now-v<2.0}
                    if raw in seen: continue  # same signal published on priority + project channels
                    seen[raw]=now
                    yield Signal.from_dict(json.loads(raw))
        finally: await ps.aclose()
    async def close(self):
        if self._client: await self._client.aclose()
