"""JSON-RPC поверх WebSocket к голосовому серверу (mediasoup).

Форматы:
  request:      {id, method, data}
  response:     {id, response: true, data} | {id, response: true, error}
  notification: {notification: true, method, data}

Нотификации обрабатываются отдельными задачами: обработчик вправе слать свои запросы, ответы на которые
читает тот же цикл чтения.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Callable, Dict, Optional

import aiohttp

_log = logging.getLogger("lolka.voice")


class Signaling:
    def __init__(
        self,
        url: str,
        on_notification: Callable[[str, dict], Any],
        on_disconnect: Optional[Callable[[], Any]] = None,
        request_timeout: float = 15.0,
    ) -> None:
        self._url = url
        self._on_notification = on_notification
        self._on_disconnect = on_disconnect
        self._request_timeout = request_timeout
        self._session: Optional[aiohttp.ClientSession] = None
        self._ws: Optional[aiohttp.ClientWebSocketResponse] = None
        self._pending: Dict[int, asyncio.Future] = {}
        self._next_id = 1
        self._reader: Optional[asyncio.Task] = None
        self._tasks: set = set()
        self._closed = False

    async def connect(self) -> None:
        self._session = aiohttp.ClientSession()
        try:
            self._ws = await self._session.ws_connect(self._url, heartbeat=15)
        except BaseException:
            await self._session.close()
            raise
        self._reader = asyncio.ensure_future(self._read_loop())

    async def _handle_notification(self, method: Any, data: dict) -> None:
        try:
            result = self._on_notification(method, data)
            if asyncio.iscoroutine(result):
                await result
        except asyncio.CancelledError:
            raise
        except Exception:
            _log.exception("voice: notification %s failed", method)

    async def _read_loop(self) -> None:
        assert self._ws is not None
        cancelled = False
        try:
            async for msg in self._ws:
                if msg.type != aiohttp.WSMsgType.TEXT:
                    continue
                try:
                    obj = msg.json()
                except ValueError:
                    continue
                if obj.get("response"):
                    fut = self._pending.pop(obj.get("id"), None)
                    if fut is not None and not fut.done():
                        err = obj.get("error")
                        if err:
                            fut.set_exception(RuntimeError(str(err)))
                        else:
                            fut.set_result(obj.get("data") or {})
                elif obj.get("notification"):
                    task = asyncio.ensure_future(self._handle_notification(obj.get("method"), obj.get("data") or {}))
                    self._tasks.add(task)
                    task.add_done_callback(self._tasks.discard)
        except asyncio.CancelledError:
            cancelled = True
            raise
        except Exception:
            if not self._closed:
                _log.exception("voice: signaling read failed")
        finally:
            for fut in self._pending.values():
                if not fut.done():
                    fut.set_exception(ConnectionError("signaling closed"))
            self._pending.clear()
            if not cancelled and not self._closed and self._on_disconnect is not None:
                try:
                    self._on_disconnect()
                except Exception:
                    _log.exception("voice: on_disconnect failed")

    async def request(self, method: str, data: Optional[dict] = None, timeout: Optional[float] = None) -> dict:
        if self._ws is None:
            raise ConnectionError("signaling closed")
        rid = self._next_id
        self._next_id += 1
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[rid] = fut
        try:
            await self._ws.send_json({"id": rid, "method": method, "data": data or {}})
            return await asyncio.wait_for(fut, timeout=self._request_timeout if timeout is None else timeout)
        finally:
            self._pending.pop(rid, None)

    async def close(self) -> None:
        self._closed = True
        current = asyncio.current_task()
        for task in list(self._tasks):
            if task is not current:
                task.cancel()
        if self._reader is not None and self._reader is not current:
            self._reader.cancel()
        try:
            if self._ws is not None:
                await self._ws.close()
        finally:
            if self._session is not None:
                await self._session.close()
