"""Транспорты mediasoup поверх нативного Peer. Порт NativeTransport.js.

Транспорт mediasoup - ICE-lite: SDP собираем сами из ответа createWebRtcTransport (sdp.py), клиентом
DTLS становимся мы (`connectTransport` с role `client` и отпечатком из локального SDP) ровно один раз.
Ловушки libdatachannel, учтённые в ядре: `setLocalDescription` вызывается вручную, пакеты шлются только
после открытия трека, объекты Track держатся сильными ссылками, закрытая последняя секция не пересогласуется.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Awaitable, Callable, List, Optional

from . import _core
from .caps import OPUS_SEND_PARAMETERS
from .events import pump
from .sdp import build_recv_offer, build_send_answer, fingerprint_from_sdp, fmtp_string

_log = logging.getLogger("lolka.voice")

CONNECT_TIMEOUT = 15.0
NEGOTIATION_TIMEOUT_MS = 10000

Request = Callable[..., Awaitable[dict]]


class PeerTransport:
    """Общее: нативный Peer, состояние и ожидание `connected`."""

    def __init__(self, name: str):
        self.peer = _core.Peer(name)
        self.closed = False
        self.state = "new"
        self._waiters: List[asyncio.Future] = []
        self._loop = asyncio.get_running_loop()
        self._unsubscribe = pump.subscribe("state", self.peer.id, self._loop, self._on_state)

    def _on_state(self, ev):
        if ev[2] in ("failed", "disconnected") and self.state == "connected" and not self.closed:
            _log.warning("voice: transport %s went %s", self.peer.id, ev[2])
        self.state = ev[2]
        for fut in list(self._waiters):
            if fut.done():
                continue
            if ev[2] == "connected":
                fut.set_result(True)
            elif ev[2] in ("failed", "closed"):
                fut.set_exception(RuntimeError(f"voice transport {ev[2]}"))

    async def wait_connected(self, timeout: float = CONNECT_TIMEOUT):
        """Дождаться connected; failed/closed и таймаут - ошибка."""
        if self.state == "connected":
            return
        if self.closed or self.state in ("failed", "closed"):
            raise RuntimeError(f"voice transport {'closed' if self.closed else self.state}")
        fut = self._loop.create_future()
        self._waiters.append(fut)
        try:
            await asyncio.wait_for(fut, timeout)
        except asyncio.TimeoutError:
            raise RuntimeError("voice transport connect timeout") from None
        finally:
            self._waiters.remove(fut)

    def close(self):
        if self.closed:
            return
        self.closed = True
        for fut in list(self._waiters):
            if not fut.done():
                fut.set_exception(RuntimeError("voice transport closed"))
        self._unsubscribe()
        self.peer.close()


class SendTransport(PeerTransport):
    """Send-транспорт: один Opus-трек SendOnly, пакеты собирает и шлёт ядро."""

    def __init__(self, name: str, params: dict, opus, ssrc: int, cname: str, parameters: Optional[dict] = None):
        super().__init__(name)
        self.params = params
        self.opus = opus
        self.parameters = dict(parameters or OPUS_SEND_PARAMETERS)
        self.ssrc = ssrc
        self.track = self.peer.add_send_audio("0", opus.pt, fmtp_string(self.parameters), ssrc, cname, opus.mid_id, opus.level_id)

    @property
    def ready(self) -> bool:
        return self.track.is_open and not self.closed

    async def connect(self, request: Request):
        """ICE + DTLS. `request` - сигналинг; connectTransport вызывается ровно один раз."""
        offer = await asyncio.to_thread(self.peer.create_offer, NEGOTIATION_TIMEOUT_MS)
        await request(
            "connectTransport",
            {"transportId": self.params["id"], "dtlsParameters": {"role": "client", "fingerprints": [fingerprint_from_sdp(offer)]}},
        )
        if self.closed:
            raise RuntimeError("voice transport closed")
        self.peer.set_remote_description(build_send_answer(self.params, self.opus, self.parameters), "answer")
        await self.wait_connected()


class RecvTransport(PeerTransport):
    """Recv-транспорт: по m-секции на консьюмер, пересогласование при добавлении и закрытии.

    Закрытая секция остаётся в SDP как `m=audio 0` (порядок и mid не меняются); закрытых секций становится
    всё больше, поэтому выше порога сессия пересоздаёт транспорт целиком.
    """

    def __init__(self, name: str, params: dict):
        super().__init__(name)
        self.params = params
        self.sections: List[dict] = []
        self._version = 1
        self._connected_once = False
        self._lock = asyncio.Lock()
        self._close_task: Optional[asyncio.Task] = None

    @property
    def closed_count(self) -> int:
        return sum(1 for s in self.sections if s["closed"])

    async def add_consumer(self, consumer: dict, request: Request, mode: int = _core.MODE_PCM):
        """Новая m-секция и пересогласование. SSRC привязывается до ответа, то есть до resumeConsumer.

        Неудавшаяся секция помечается закрытой, а не вычёркивается: mid и порядок секций должны сохраняться.
        """
        section = {"consumer": consumer, "closed": False}
        self.sections.append(section)
        ssrc = consumer["rtpParameters"]["encodings"][0]["ssrc"]
        self.peer.add_consumer(ssrc, ssrc, mode)
        try:
            async with self._lock:
                await self._negotiate(request)
        except BaseException:
            self._mark_closed(section)
            raise

    def _mark_closed(self, section: dict):
        if section["closed"]:
            return
        section["closed"] = True
        ssrc = section["consumer"]["rtpParameters"]["encodings"][0]["ssrc"]
        try:
            self.peer.remove_consumer(ssrc)
        except Exception:
            pass

    def set_mode(self, ssrc: int, mode: int):
        if not self.closed:
            self.peer.set_consumer_mode(ssrc, mode)

    def close_consumer(self, consumer_id: str, request: Request) -> "asyncio.Future":
        """Закрыть секцию консьюмера (`m=audio 0`); близкие по времени закрытия сливаются в одно пересогласование."""
        done = self._loop.create_future()
        done.set_result(None)
        section = next((s for s in self.sections if s["consumer"]["id"] == consumer_id and not s["closed"]), None)
        if section is None:
            return done
        self._mark_closed(section)
        if self._close_task is not None:
            return self._close_task
        self._close_task = asyncio.ensure_future(self._negotiate_closed(request))
        return self._close_task

    async def _negotiate_closed(self, request: Request):
        async with self._lock:
            self._close_task = None
            # libdatachannel не принимает offer без активных секций: закрытие последней ждёт следующего consume
            if self.closed or not any(not s["closed"] for s in self.sections):
                return
            await self._negotiate(request)

    async def _negotiate(self, request: Request):
        if self.closed:
            raise RuntimeError("voice transport closed")
        offer = build_recv_offer(self.params, self.sections, self._version)
        self._version += 1
        answer = await asyncio.to_thread(self.peer.answer_offer, offer, NEGOTIATION_TIMEOUT_MS)
        if not self._connected_once:
            self._connected_once = True
            try:
                await request(
                    "connectTransport",
                    {"transportId": self.params["id"], "dtlsParameters": {"role": "client", "fingerprints": [fingerprint_from_sdp(answer)]}},
                )
                await self.wait_connected()
            except BaseException:
                self._connected_once = False
                raise
        self._release_closed_tracks()

    def _release_closed_tracks(self):
        # Track и RtcpReceivingSession закрытых секций больше не нужны
        mids = [s["consumer"]["rtpParameters"]["mid"] for s in self.sections if s["closed"]]
        if mids and not self.closed:
            self.peer.release_tracks(mids)

    def close(self):
        task, self._close_task = self._close_task, None
        if task is not None:
            task.cancel()
        super().close()
