"""Сессия голоса с одним голосовым сервером: сигналинг, send-транспорт, produce, приём.

Контракт для VoiceClient (lolka.py, pylolka): `on_track(remote, user_id, producer_id)` получает `RemoteAudio` (источник, не вид; `remote.track()` даёт новый вид, `remote.subscribe_pcm(write)` - подписку); `start()`, `close()`, `request_receive()`, `stats()`,
`on_closed(reason)`, `on_track_ended(producer_id)`, `endpoint`, `token`, `receiving`, `consumers`.
`on_closed` вызывается, когда сессия закончилась не по инициативе владельца: `"kicked"` (сервер выкинул пира
из комнаты, например при переезде в другой канал) или `"disconnected"` (оборвался сигналинг либо пропал уже
поднятый транспорт: UDP до сервера не ходит).

Порядок старта - как `_startSession` в lolka.js: сигналинг, router caps, send-транспорт, produce, отправитель,
приём (если запрошен). `Player` принадлежит владельцу и переживает сессии: сессия только подключает к нему свой
send-трек и отключает при закрытии.
"""

from __future__ import annotations

import asyncio
import logging
import random
from typing import Any, Callable, Dict, Optional

from . import _core
from .lifecycle import init
from .caps import opus_from_caps, produce_rtp_parameters
from .player import Player
from .receive import DEFAULT_MAX_CLOSED_SECTIONS, Receiver, RecvSession, RemoteAudio
from .signaling import Signaling
from .transport import DISCONNECTED_GRACE, PeerTransport, SendTransport

_log = logging.getLogger("lolka.voice")


class VoiceSession:
    #: сколько закрытых секций терпит recv-транспорт до пересоздания
    recv_rebuild_threshold = DEFAULT_MAX_CLOSED_SECTIONS

    def __init__(
        self,
        endpoint: str,
        token: str,
        *,
        player: Optional[Player] = None,
        receive: bool = False,
        on_closed: Optional[Callable[[str], Any]] = None,
        on_track_ended: Optional[Callable[[str], Any]] = None,
        on_track: Optional[Callable[[RemoteAudio, Any, str], Any]] = None,
        request_timeout: float = 15.0,
        disconnected_grace: float = DISCONNECTED_GRACE,
    ) -> None:
        init()
        self._endpoint = endpoint
        self._token = token
        self._on_closed = on_closed
        self._on_track_ended = on_track_ended
        self._on_track = on_track
        self._request_timeout = request_timeout
        self._disconnected_grace = disconnected_grace
        self.player: Player = player if player is not None else Player()
        self._own_player = player is None
        self.receiver = Receiver()

        self.signaling: Optional[Signaling] = None
        self.send_transport: Optional[SendTransport] = None
        self.opus = None
        self._recv: Optional[RecvSession] = None
        self._receive_wanted = receive
        self._receiving = False
        self._producers_synced = False
        self._receive_lock = asyncio.Lock()
        self._started = False
        self._close_notified = False
        self._pending_close: Optional[str] = None
        self._closed = False
        self._tasks: set = set()

    # состояние

    @property
    def endpoint(self) -> str:
        return self._endpoint

    @property
    def token(self) -> str:
        return self._token

    @property
    def receiving(self) -> bool:
        """Включён ли приём чужого звука (создан recv-транспорт)."""
        return self._receiving

    @property
    def consumers(self) -> Dict[str, RemoteAudio]:
        """Живые консьюмеры по producerId."""
        return self._recv._consumers if self._recv is not None else {}

    def stats(self) -> Dict[str, Any]:
        """Счётчики исходящего потока, `receiving`, число consumers и состояние send-транспорта."""
        data: Dict[str, Any] = dict(self.player.stats())
        data["receiving"] = self._receiving
        data["consumers"] = len(self.consumers)
        data["transport_state"] = self.send_transport.state if self.send_transport is not None else None
        return data

    def request_receive(self) -> None:
        """Включить приём чужого звука (идемпотентно); вызывать из потока event loop.

        Приём, однажды включённый, остаётся до конца сессии: на сервере нельзя закрыть consumer.
        """
        self._receive_wanted = True
        # приём без синхронизации со списком продюсеров (getProducers упал) повторяется: consume уже дедуплицирует
        if self._started and not self._closed and not (self._receiving and self._producers_synced):
            task = asyncio.ensure_future(self._enable_receive_task())
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _enable_receive_task(self) -> None:
        try:
            await self.enable_receive()
        except asyncio.CancelledError:
            raise
        except Exception:
            if not self._closed:
                _log.exception("voice: failed to enable receiving")

    # запросы

    def _signaling_url(self) -> str:
        ep = self._endpoint or ""
        if "://" not in ep:
            ep = "ws://" + ep
        sep = "&" if "?" in ep else "?"
        return f"{ep}{sep}token={self._token}"

    async def _request(self, method: str, data: Optional[dict] = None) -> dict:
        sig = self.signaling
        if sig is None:
            raise ConnectionError("signaling closed")
        return await sig.request(method, data, timeout=self._request_timeout)

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("voice connection was closed while starting")

    # старт

    async def start(self) -> None:
        try:
            await self._start()
        except BaseException as exc:
            # любой сбой (в том числе закрытие во время старта): добиваем всё, что успело подняться -
            # сигналинг, транспорты, «призрачный» пир в SFU
            closed_meanwhile = self._closed
            self._closed = True
            await self._cleanup()
            if closed_meanwhile and isinstance(exc, Exception) and not isinstance(exc, RuntimeError):
                raise RuntimeError("voice connection was closed while starting") from exc
            raise
        self._started = True
        pending, self._pending_close = self._pending_close, None
        if pending is not None:
            self._notify_closed(pending)

    async def _start(self) -> None:
        self.signaling = Signaling(
            self._signaling_url(),
            self._on_notification,
            on_disconnect=lambda: self._notify_closed("disconnected"),
            request_timeout=self._request_timeout,
        )
        await self.signaling.connect()
        self._check_open()

        caps = await self._request("getRouterRtpCapabilities", {})
        self._check_open()
        self.opus = opus_from_caps(caps)

        ssrc = random.getrandbits(32)
        cname = f"lolka-{random.getrandbits(32):x}"
        params = await self._request("createWebRtcTransport", {"direction": "send", "bwe": False})
        self._check_open()
        transport = SendTransport(
            "lolka-send", params, self.opus, ssrc, cname, on_lost=self._on_transport_lost, disconnected_grace=self._disconnected_grace
        )
        self.send_transport = transport
        await transport.connect(self._request)
        self._check_open()

        await self._request(
            "produce",
            {"transportId": params["id"], "kind": "audio", "rtpParameters": produce_rtp_parameters(self.opus, ssrc, cname), "appData": {"source": "mic"}},
        )
        self._check_open()
        _log.debug("voice: producer created ssrc=%s", ssrc)
        self.player.attach(transport.track, self.opus.pt, ssrc, "0", self.opus.mid_id, self.opus.level_id)

        if self._receive_wanted:
            await self.enable_receive()

    async def enable_receive(self) -> None:
        """Включить приём: recv-транспорт, getProducers, consume всех аудио-продюсеров. Идемпотентно."""
        async with self._receive_lock:
            if self._closed:
                return
            if not self._receiving:
                session = RecvSession(
                    self._request,
                    self.opus,
                    "lolka",
                    self.receiver,
                    self._deliver_track,
                    on_track_ended=self._track_ended,
                    on_error=self._recv_error,
                    max_closed_sections=self.recv_rebuild_threshold,
                    on_transport_lost=self._on_transport_lost,
                    disconnected_grace=self._disconnected_grace,
                )
                self._recv = session
                try:
                    await session.start()
                    self._check_open()
                    self._receiving = True
                except BaseException:
                    self._recv = None
                    session.close()
                    raise
            if self._producers_synced:
                return
            res = await self._request("getProducers", {})
            self._check_open()
            for p in res.get("producers", []):
                await self._consume(p.get("producerId"), p.get("userId"), p.get("kind"), p.get("peerId"))
                self._check_open()
            self._producers_synced = True

    async def _consume(self, producer_id: Any, user_id: Any, kind: Any, peer_id: Any = None) -> None:
        # бот слушает только голос: видео-продюсеры (камера и т.п.) не потребляем
        recv = self._recv
        if kind != "audio" or not producer_id or recv is None or self._closed:
            return
        try:
            await recv.consume(producer_id, user_id, peer_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            if not recv.closed:
                _log.exception("voice: consume failed producer=%s", producer_id)

    def _deliver_track(self, remote: RemoteAudio) -> None:
        if self._on_track is None:
            return
        # источник без вида: декодирование включается, пока жив хотя бы один вид (`remote.track()`) или подписка PCM
        self._on_track(remote, remote.user_id, remote.producer_id)

    def _track_ended(self, producer_id: str) -> None:
        if self._on_track_ended is not None:
            self._on_track_ended(producer_id)

    def _recv_error(self, error: BaseException) -> None:
        if not self._closed:
            _log.warning("voice: receive side failed: %s", error)

    # уведомления сервера

    def _notify_closed(self, reason: str) -> None:
        if self._closed or self._close_notified:
            return
        if not self._started:
            # закрытие во время start(): сообщим владельцу, когда сессия поднимется
            if self._pending_close is None:
                self._pending_close = reason
            return
        self._close_notified = True
        if self._on_closed is not None:
            try:
                self._on_closed(reason)
            except Exception:
                _log.exception("voice: on_closed failed")

    def _on_transport_lost(self, state: str, transport: PeerTransport) -> None:
        # поднятый транспорт пропал при живом сигналинге: закрываем сессию так же, как при обрыве сигналинга
        if self._closed:
            return
        _log.warning("voice: transport %s lost (%s), closing session", transport.peer.id, state)
        self._notify_closed("disconnected")

    async def _on_notification(self, method: str, data: dict) -> None:
        _log.debug("voice: notification %s %s", method, data)
        recv = self._recv
        if method == "newProducer":
            if self._receiving and not self._close_notified and self._pending_close is None:
                await self._consume(data.get("producerId"), data.get("userId"), data.get("kind"), data.get("peerId"))
        elif method == "producerClosed":
            if recv is not None and data.get("producerId"):
                recv.producer_closed(data["producerId"])
        elif method == "peerClosed":
            if recv is not None:
                recv.peer_closed(data.get("peerId"))
        elif method == "consumerClosed":
            if recv is not None and data.get("consumerId"):
                recv.consumer_closed(data["consumerId"])
        elif method == "kicked":
            self._notify_closed("kicked")

    # закрытие

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        await self._cleanup()

    async def _cleanup(self) -> None:
        """Освобождает всё, что успело подняться; безопасно вызывать повторно."""
        for task in list(self._tasks):
            task.cancel()
        recv, self._recv = self._recv, None
        if recv is not None:
            recv.close()
        transport, self.send_transport = self.send_transport, None
        if transport is not None:
            # отправитель переживает сессию: отключаем только свой трек
            self.player.detach(transport.track)
            transport.close()
        if self._own_player:
            self.player.close()
        signaling, self.signaling = self.signaling, None
        if signaling is not None:
            try:
                await signaling.close()
            except Exception:
                pass
