"""Unix-socket transport (§6.3): NDJSON lines, length-safe broadcast."""
from __future__ import annotations
import asyncio, json, os
from interferon.signals.schema import Signal
from interferon.log import get_logger
logger=get_logger(__name__)
class SocketTransport:
    def __init__(self, socket_path: str):
        self.socket_path=socket_path; self._writers:set[asyncio.StreamWriter]=set(); self._server=None
    async def start(self):
        if os.path.exists(self.socket_path): os.unlink(self.socket_path)
        self._server=await asyncio.start_unix_server(self._accept, path=self.socket_path)
    async def _accept(self, reader, writer):
        self._writers.add(writer)
        try:
            while await reader.readline(): pass
        except Exception: logger.debug('socket client read ended with error', exc_info=True)
        finally: self._writers.discard(writer);
        try: writer.close()
        except Exception: logger.debug('error closing socket client', exc_info=True)
    async def publish(self, sig: Signal):
        data=(json.dumps(sig.to_dict())+"\n").encode(); dead=set()
        for w in list(self._writers):
            try: w.write(data); await w.drain()
            except Exception: logger.debug('socket client unreachable; dropping writer', exc_info=True); dead.add(w)
        self._writers-=dead
    async def close(self):
        if self._server: self._server.close(); await self._server.wait_closed()
        for w in list(self._writers):
            try: w.close()
            except Exception: logger.debug('error closing socket writer', exc_info=True)
        if os.path.exists(self.socket_path):
            try: os.unlink(self.socket_path)
            except OSError: logger.debug('could not unlink socket path on close', exc_info=True)
async def connect_unix(socket_path: str):
    reader,writer=await asyncio.open_unix_connection(socket_path)
    try:
        while True:
            line=await reader.readline()
            if not line: break
            try: yield Signal.from_dict(json.loads(line.decode()))
            except Exception: logger.warning('discarding malformed signal frame', exc_info=True); continue
    finally:
        try: writer.close()
        except Exception: logger.debug('error closing unix connection', exc_info=True)
