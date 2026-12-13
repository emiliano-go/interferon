"""Docker socket event stream with async + exponential backoff."""

import asyncio, time
from collections.abc import Callable, Awaitable
from typing import Any
import aiodocker

from interferon.log import get_logger

logger = get_logger(__name__)

class DockerListener:
    """Streams container events from docker daemon.
    Calls callback(event_dict) for each event. Reconnects
    with exponential backoff on stream drops.
    """

    def __init__(
            self,
            callback : Callable[[dict[str, Any]], Awaitable[None]],
            *,
            backoff_base: float = 1.0,
            backoff_max : float = 60.0,
            on_reconnect: Callable[[], Awaitable[None]] | None = None,
            on_disconnect: Callable[[], None] | None = None,
    ) -> None:
        self.on_reconnect = on_reconnect
        self.on_disconnect = on_disconnect

        self.callback = callback
        self.backoff_base = backoff_base
        self.backoff_max = backoff_max
        self._client : aiodocker.Docker | None = None
        self._stopped = False

    async def start(self) -> None:
        """Connect to Docker and stream events untill stopped"""

        self._stopped = False
        attempt = 0
        boot_since = int(time.time()) - 10  # first subscribe replays events from before boot (covers containers created while reconciling)

        while not self._stopped:
            try:
                self._client = aiodocker.Docker()
                logger.info("Connected to Docker daemon")
                if attempt:
                    if self.on_disconnect: self.on_disconnect()
                    if self.on_reconnect:
                        try: await self.on_reconnect()
                        except Exception: logger.exception("re-reconcile failed")

                sub = self._client.events.subscribe(since=boot_since, filters = {"type" : ["container"]}) if attempt == 0 else self._client.events.subscribe(filters = {"type" : ["container"]})
                while True:
                    event = await sub.get()
                    if event is None:
                        break
                    if self._stopped:
                        break

                    try:
                        await self.callback(event)

                    except Exception:
                        logger.exception("Uncaught error in event callback")

                    attempt = 0

            except asyncio.CancelledError:
                logger.info("Listener cancelled")
                break

            except Exception:
                attempt += 1
                delay = min(self.backoff_base * 2 ** (attempt - 1), self.backoff_max)
                logger.warning(f"Docker connection lost, reconnecting in {delay}s, attempt {attempt}")
                await asyncio.sleep(delay)

            finally:
                if self._client:
                    await self._client.close()
                    self._client = None

    async def stop(self) -> None:
        """Signal the listener to disconnect on the next iteration"""
        self._stopped = True
        if self._client:
            await self._client.close()

class DockerAdapter:
    """aiodocker-backed DockerLike for reconciliation (§5.3/§10.5)."""
    async def list_containers(self, all: bool=True):
        import aiodocker
        async with aiodocker.Docker() as d:
            cs=await d.containers.list(all=all)
            return [await c.show() if hasattr(c,'show') else c for c in cs]
    async def recent_events(self, since: float, until: float):
        import aiodocker
        async with aiodocker.Docker() as d:
            sub=d.events.subscribe(since=int(since), until=int(until)+1, filters={"type": ["container"]})  # +1 makes boundary second inclusive
            out=[]
            while True:
                try: ev=await asyncio.wait_for(sub.get(), timeout=10)
                except asyncio.TimeoutError: break
                if ev is None: break
                out.append(ev)
            return out
