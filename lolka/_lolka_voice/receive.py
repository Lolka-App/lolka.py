"""Приём чужого звука. Порт Receiver.js.

Приём включается только по запросу: recv-транспорт создаётся, когда сессии нужно слушать (`request_receive`).
Разбор RTP и декодирование Opus делает ядро; сюда звук приходит пачками PCM (48 кГц, s16, стерео) раз в 40 мс.
"""

from __future__ import annotations

import asyncio
import logging
import weakref
from collections import deque
from fractions import Fraction
from typing import Any, Awaitable, Callable, Deque, Dict, List, Optional, Tuple

from . import _core
from .caps import recv_capabilities
from .errors import MediaStreamError
from .events import pump
from .transport import DISCONNECTED_GRACE, RecvTransport

_log = logging.getLogger("lolka.voice")

SAMPLE_RATE = 48000
FRAME_BYTES = 960 * 2 * 2
# Сколько кадров по 20 мс держит вид трека, пока из него не читают (500 мс)
VIEW_BACKLOG_FRAMES = 25
DEFAULT_MAX_CLOSED_SECTIONS = 128
CLOSE_GRACE = 0.1

Request = Callable[..., Awaitable[dict]]


class RemoteAudioTrack:
    """Вид входящего звука одного участника, совместимый по методам с aiortc `MediaStreamTrack`.

    `kind`, `id`, `readyState`, `await recv() -> av.AudioFrame` (s16, стерео, 48 кГц, `pts` из RTP timestamp,
    `time_base = 1/48000`), `stop()`, `on('ended', callback)`. Конец звука - `MediaStreamError` из `recv()`.
    Вид держит не больше `VIEW_BACKLOG_FRAMES` кадров: отставший читатель теряет самые старые.
    `av` импортируется лениво, только в `recv()`.
    """

    kind = "audio"

    def __init__(self, source: "RemoteAudio") -> None:
        self._source = source
        self._loop = asyncio.get_running_loop()
        self._frames: Deque[Tuple[int, bytes]] = deque(maxlen=VIEW_BACKLOG_FRAMES)
        self._waiter: Optional[asyncio.Future] = None
        self._listeners: Dict[str, List[Callable]] = {}
        self._ended = False
        source._add_view(self)

    @property
    def id(self) -> str:
        return self._source.producer_id

    @property
    def user_id(self) -> Any:
        return self._source.user_id

    @property
    def producer_id(self) -> str:
        return self._source.producer_id

    @property
    def readyState(self) -> str:
        return "ended" if self._ended else "live"

    def view(self) -> "RemoteAudioTrack":
        """Ещё один независимый вид того же звука (у каждого получателя свой слот кадров)."""
        return RemoteAudioTrack(self._source)

    def on(self, event: str, callback: Optional[Callable] = None):
        """Подписаться на событие (поддерживается `'ended'`); без `callback` работает как декоратор."""

        def register(cb: Callable) -> Callable:
            self._listeners.setdefault(event, []).append(cb)
            return cb

        return register(callback) if callback is not None else register

    def remove_listener(self, event: str, callback: Callable) -> None:
        try:
            self._listeners.get(event, []).remove(callback)
        except ValueError:
            pass

    def stop(self) -> None:
        """Перестать получать звук этого вида; сервер консьюмер не закрывает."""
        self._source._remove_view(self)
        self._end()

    def _push(self, first_ts: int, pcm: bytes) -> None:
        if self._ended:
            return
        pos = 0
        index = 0
        while pos < len(pcm):
            chunk = pcm[pos : pos + FRAME_BYTES]
            self._frames.append(((first_ts + index * 960) & 0xFFFFFFFF, chunk))
            pos += FRAME_BYTES
            index += 1
        waiter = self._waiter
        if waiter is not None and not waiter.done():
            waiter.set_result(None)

    def _end(self) -> None:
        if self._ended:
            return
        self._ended = True
        waiter = self._waiter
        if waiter is not None and not waiter.done():
            waiter.set_result(None)
        for cb in list(self._listeners.get("ended", ())):
            try:
                cb()
            except Exception:
                _log.exception("voice: 'ended' listener failed")

    async def recv(self):
        """Следующий кадр звука как `av.AudioFrame`."""
        while True:
            if self._frames:
                pts, chunk = self._frames.popleft()
                return _audio_frame(pts, chunk)
            if self._ended:
                raise MediaStreamError
            self._waiter = self._loop.create_future()
            # вид, из которого ждут кадр, держится источником: задача чтения без собственных ссылок (как
            # `ensure_future(read(track))` из синхронного колбэка) не должна умереть вместе с видом при сборке мусора
            self._source._reading.add(self)
            try:
                await self._waiter
            finally:
                self._waiter = None
                self._source._reading.discard(self)


def _audio_frame(pts: int, chunk: bytes):
    import av

    frame = av.AudioFrame(format="s16", layout="stereo", samples=len(chunk) // 4)
    frame.sample_rate = SAMPLE_RATE
    frame.planes[0].update(chunk)
    frame.pts = pts
    frame.time_base = Fraction(1, SAMPLE_RATE)
    return frame


class PcmSubscription:
    """Подписка на пачки PCM участника: `write(pcm, user_id)` один раз на пачку (в потоке event loop)."""

    def __init__(self, source: "RemoteAudio", write: Callable[[bytes, Any], Any]) -> None:
        self._source = source
        self.write = write
        self.closed = False

    @property
    def producer_id(self) -> str:
        return self._source.producer_id

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        self._source._remove_subscription(self)


class RemoteAudio:
    """Входящий звук одного продюсера: переживает пересоздание recv-транспорта (меняются consumer_id и ssrc)."""

    def __init__(self, user_id: Any, producer_id: str, consumer_id: str, ssrc: int, peer_id: Optional[str] = None) -> None:
        self.user_id = user_id
        self.producer_id = producer_id
        self.consumer_id = consumer_id
        self.ssrc = ssrc
        self.peer_id = peer_id
        self.ended = False
        self.announced = False  # on_track уже вызван
        self.mode = _core.MODE_NONE
        self._views: Dict[int, weakref.ref] = {}
        self._reading: set = set()  # виды, из которых прямо сейчас ждут кадр (сильные ссылки)
        self._subs: List[PcmSubscription] = []
        self._set_mode: Optional[Callable[["RemoteAudio", int], None]] = None

    def _wanted(self) -> bool:
        return bool(self._views) or bool(self._subs)

    def _update_mode(self) -> None:
        if self.ended:
            return
        mode = _core.MODE_PCM if self._wanted() else _core.MODE_NONE
        if mode != self.mode:
            self.mode = mode
            if self._set_mode is not None:
                self._set_mode(self, mode)

    def _add_view(self, view: RemoteAudioTrack) -> None:
        key = id(view)
        self._views[key] = weakref.ref(view, lambda _r, k=key: self._view_gone(k))
        if self.ended:
            view._end()
            return
        self._update_mode()

    def _view_gone(self, key: int) -> None:
        self._views.pop(key, None)
        self._update_mode()

    def _remove_view(self, view: RemoteAudioTrack) -> None:
        self._views.pop(id(view), None)
        self._update_mode()

    def subscribe_pcm(self, write: Callable[[bytes, Any], Any]) -> PcmSubscription:
        sub = PcmSubscription(self, write)
        self._subs.append(sub)
        self._update_mode()
        return sub

    def _remove_subscription(self, sub: PcmSubscription) -> None:
        try:
            self._subs.remove(sub)
        except ValueError:
            return
        self._update_mode()

    def track(self) -> RemoteAudioTrack:
        """Новый вид звука (его получает колбэк `on_track`)."""
        return RemoteAudioTrack(self)

    def _push(self, first_ts: int, pcm: bytes) -> None:
        for ref in list(self._views.values()):
            view = ref()
            if view is not None:
                view._push(first_ts, pcm)
        for sub in list(self._subs):
            try:
                sub.write(pcm, self.user_id)
            except Exception:
                _log.exception("voice: PCM subscriber failed")

    def _end(self) -> None:
        if self.ended:
            return
        self.ended = True
        for ref in list(self._views.values()):
            view = ref()
            if view is not None:
                view._end()
        self._views.clear()
        for sub in list(self._subs):
            sub.closed = True
        self._subs.clear()


class Receiver:
    """Приёмник сессии: звук участников по producerId и подписки на PCM."""

    def __init__(self) -> None:
        self._tracks: Dict[str, RemoteAudio] = {}

    @property
    def tracks(self) -> Dict[str, RemoteAudio]:
        """Живые треки по producerId."""
        return self._tracks

    def subscribe_pcm(self, producer_id: str, write: Callable[[bytes, Any], Any]) -> PcmSubscription:
        """Пачки PCM участника: `write(pcm, user_id)`; подписка включает декодирование этого консьюмера.

        `KeyError`, если трек участника не найден.
        """
        return self._tracks[producer_id].subscribe_pcm(write)

    def _track_added(self, track: RemoteAudio) -> None:
        self._tracks[track.producer_id] = track

    def _track_closed(self, track: RemoteAudio) -> None:
        if self._tracks.get(track.producer_id) is track:
            del self._tracks[track.producer_id]
        track._end()

    def _session_closed(self) -> None:
        for track in list(self._tracks.values()):
            track._end()
        self._tracks.clear()


class RecvSession:
    """Recv-сессия с одним голосовым сервером: транспорт и консьюмеры.

    Закрытые консьюмеры остаются в SDP как `m=audio 0`; когда их больше порога, транспорт пересоздаётся
    (новый recv-транспорт, активные продюсеры consume заново, треки и подписки сохраняются).
    """

    def __init__(
        self,
        request: Request,
        opus,
        name: str,
        receiver: Receiver,
        on_track: Callable[[RemoteAudio], Any],
        on_track_ended: Optional[Callable[[str], Any]] = None,
        on_error: Optional[Callable[[BaseException], Any]] = None,
        max_closed_sections: int = DEFAULT_MAX_CLOSED_SECTIONS,
        on_transport_lost: Optional[Callable[[str, RecvTransport], Any]] = None,
        disconnected_grace: float = DISCONNECTED_GRACE,
    ) -> None:
        self._request = request
        self._opus = opus
        self._name = name
        self._receiver = receiver
        self._on_track = on_track
        self._on_track_ended = on_track_ended
        self._on_error = on_error or (lambda error: None)
        self._max_closed = max_closed_sections
        self._on_transport_lost = on_transport_lost
        self._disconnected_grace = disconnected_grace
        self._consumers: Dict[str, RemoteAudio] = {}
        self._by_consumer_id: Dict[str, RemoteAudio] = {}
        self._by_ssrc: Dict[int, RemoteAudio] = {}
        self._pending: Dict[str, dict] = {}
        self._transport: Optional[RecvTransport] = None
        self._starting: Optional[asyncio.Future] = None
        self._rebuilding: Optional[asyncio.Future] = None
        self._unsubscribers: Dict[int, Callable[[], None]] = {}
        self._tasks: set = set()
        self.rebuilds = 0
        self.closed = False

    @property
    def consumer_count(self) -> int:
        return len(self._consumers)

    @property
    def transport(self) -> Optional[RecvTransport]:
        return self._transport

    async def start(self) -> None:
        self._starting = asyncio.ensure_future(self._start())
        await self._starting

    def _new_transport(self, params: dict) -> RecvTransport:
        transport = RecvTransport(f"{self._name}-recv", params, self._transport_lost, self._disconnected_grace)
        self._unsubscribers[id(transport)] = pump.subscribe("audio", transport.peer.id, transport._loop, self._on_audio)
        return transport

    def _transport_lost(self, state: str, transport: RecvTransport) -> None:
        # закрытие сессии и плановое пересоздание закрывают транспорт сами (потери нет); сюда доходит только настоящая
        if not self.closed and self._on_transport_lost is not None:
            self._on_transport_lost(state, transport)

    def _close_transport(self, transport: RecvTransport) -> None:
        unsubscribe = self._unsubscribers.pop(id(transport), None)
        if unsubscribe is not None:
            unsubscribe()
        transport.close()

    async def _start(self) -> None:
        params = await self._request("createWebRtcTransport", {"direction": "recv", "bwe": False})
        if self.closed:
            return
        self._transport = self._new_transport(params)

    def _on_audio(self, ev: tuple) -> None:
        _, _peer_id, key, _frames, first_ts, pcm = ev
        # SSRC консьюмера не равен SSRC продюсера: ищем по encodings[0].ssrc из ответа consume
        track = self._by_ssrc.get(key)
        if track is not None:
            track._push(first_ts, pcm)

    def _set_mode(self, track: RemoteAudio, mode: int) -> None:
        transport = self._transport
        if transport is not None:
            transport.set_mode(track.ssrc, mode)

    async def _ready(self) -> None:
        if self._starting is not None:
            await self._starting
        while self._rebuilding is not None:
            await asyncio.shield(self._rebuilding)

    def _spawn(self, coro) -> asyncio.Future:
        task = asyncio.ensure_future(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    def consume(self, producer_id: str, user_id: Any, peer_id: Optional[str] = None) -> "asyncio.Future":
        """Consume продюсера; закрытие продюсера по ходу тихо отменяет, ошибки пробрасываются."""
        if self.closed or producer_id in self._consumers or producer_id in self._pending:
            done = asyncio.get_running_loop().create_future()
            done.set_result(None)
            return done
        entry = {"closed": False, "consumer_id": None, "peer_id": peer_id, "done": None}
        self._pending[producer_id] = entry
        task = asyncio.ensure_future(self._consume(entry, producer_id, user_id))
        entry["done"] = task
        task.add_done_callback(lambda _t: self._pending.pop(producer_id, None))
        return task

    async def _consume(self, entry: dict, producer_id: str, user_id: Any) -> None:
        def gone() -> bool:
            return self.closed or entry["closed"]

        async def failed(error: BaseException):
            # ответ-ошибка на consume может обогнать уведомление о закрытии продюсера: даём ему шанс дойти
            if not gone():
                await asyncio.sleep(CLOSE_GRACE)
            if gone():
                return
            raise error

        await self._ready()
        if gone():
            return
        transport = self._transport
        assert transport is not None
        try:
            params = await self._request(
                "consume", {"transportId": transport.params["id"], "producerId": producer_id, "rtpCapabilities": recv_capabilities(self._opus)}
            )
        except Exception as error:
            return await failed(error)
        entry["consumer_id"] = params["id"]
        if gone():
            return
        ssrc = params["rtpParameters"]["encodings"][0]["ssrc"]
        track = RemoteAudio(user_id if user_id is None else str(user_id), producer_id, params["id"], ssrc, entry["peer_id"])
        track._set_mode = self._set_mode
        mode = track.mode  # NONE: декодирование включает первый вид или подписка
        try:
            await transport.add_consumer(params, self._request, mode)
        except Exception as error:
            return await failed(error)
        if gone():
            self._close_section(transport, params["id"])
            return
        # привязка SSRC до resumeConsumer: первые пакеты не теряются (в lolka.js привязка идёт после resume)
        self._consumers[producer_id] = track
        self._by_consumer_id[params["id"]] = track
        self._by_ssrc[ssrc] = track
        try:
            await self._request("resumeConsumer", {"consumerId": params["id"]})
        except Exception as error:
            try:
                await failed(error)
            finally:
                self._discard(track)
                self._close_section(transport, params["id"])
            return
        if gone() or self._consumers.get(producer_id) is not track:
            if self._consumers.get(producer_id) is track:
                self._discard(track)
            self._close_section(transport, params["id"])
            return
        self._receiver._track_added(track)
        track.announced = True
        try:
            self._on_track(track)
        except Exception:
            _log.exception("voice: on_track failed")

    def _discard(self, track: RemoteAudio) -> None:
        if self._consumers.get(track.producer_id) is track:
            del self._consumers[track.producer_id]
        self._by_consumer_id.pop(track.consumer_id, None)
        self._by_ssrc.pop(track.ssrc, None)

    def producer_closed(self, producer_id: str) -> None:
        pending = self._pending.get(producer_id)
        if pending is not None:
            pending["closed"] = True
        track = self._consumers.get(producer_id)
        if track is not None:
            self._drop(track)

    def peer_closed(self, peer_id: Optional[str]) -> None:
        """Участник вышел из комнаты: сервер шлёт peerClosed (producerClosed в этом случае нет)."""
        if not peer_id:
            return
        for entry in self._pending.values():
            if entry["peer_id"] == peer_id:
                entry["closed"] = True
        for track in [t for t in self._consumers.values() if t.peer_id == peer_id]:
            self._drop(track)

    def consumer_closed(self, consumer_id: str) -> None:
        for entry in self._pending.values():
            if entry["consumer_id"] == consumer_id:
                entry["closed"] = True
        track = self._by_consumer_id.get(consumer_id)
        if track is not None:
            self._drop(track)

    def _close_server_transport(self, transport_id: str) -> None:
        # Старый транспорт закрываем и на SFU (closeTransport), чтобы он не слал трафик в закрытый сокет.
        # На SFU без этого метода ответ будет «неизвестный метод»: это только строка в debug-логе.
        async def run():
            try:
                await self._request("closeTransport", {"transportId": transport_id})
            except Exception as error:
                _log.debug("voice: closeTransport %s failed: %s", transport_id, error)

        self._spawn(run())

    def _close_section(self, transport: RecvTransport, consumer_id: str) -> None:
        # пересогласование закрытой секции: сбой не важен, если транспорт уже закрыт или пересоздан
        task = transport.close_consumer(consumer_id, self._request)

        def done(t: asyncio.Future) -> None:
            if t.cancelled():
                return
            error = t.exception()
            if error is not None and not transport.closed and not self.closed:
                self._on_error(error)

        task.add_done_callback(done)

    def _drop(self, track: RemoteAudio) -> None:
        self._discard(track)
        self._receiver._track_closed(track)
        transport = self._transport
        if transport is not None:
            self._close_section(transport, track.consumer_id)
            if transport.closed_count > self._max_closed:
                self._rebuild()
        if track.announced and self._on_track_ended is not None:
            try:
                self._on_track_ended(track.producer_id)
            except Exception:
                _log.exception("voice: on_track_ended failed")

    def _rebuild(self) -> None:
        """Пересоздание recv-стороны: новый транспорт, активные продюсеры consume заново, треки сохраняются."""
        if self._rebuilding is not None or self.closed:
            return

        async def run():
            await asyncio.gather(*[e["done"] for e in self._pending.values()], return_exceptions=True)
            if self.closed:
                return
            params = await self._request("createWebRtcTransport", {"direction": "recv", "bwe": False})
            fresh = self._new_transport(params)
            try:
                bound = []
                for track in list(self._consumers.values()):
                    if self.closed:
                        break
                    try:
                        consumer = await self._request(
                            "consume", {"transportId": params["id"], "producerId": track.producer_id, "rtpCapabilities": recv_capabilities(self._opus)}
                        )
                        await fresh.add_consumer(consumer, self._request, track.mode)
                        await self._request("resumeConsumer", {"consumerId": consumer["id"]})
                        bound.append((track, consumer))
                    except Exception:
                        # участник мог уйти за время пересоздания: уведомление о закрытии продюсера дойдёт с задержкой
                        await asyncio.sleep(CLOSE_GRACE)
                        if self._consumers.get(track.producer_id) is track:
                            raise
                if self.closed:
                    raise RuntimeError("voice session closed")
                old = self._transport
                self._transport = fresh
                for track, consumer in bound:
                    if self._consumers.get(track.producer_id) is not track:
                        self._close_section(fresh, consumer["id"])  # участник ушёл за время пересоздания
                        continue
                    self._by_consumer_id.pop(track.consumer_id, None)
                    self._by_ssrc.pop(track.ssrc, None)
                    track.consumer_id = consumer["id"]
                    track.ssrc = consumer["rtpParameters"]["encodings"][0]["ssrc"]
                    self._by_consumer_id[track.consumer_id] = track
                    self._by_ssrc[track.ssrc] = track
                    # режим мог смениться за время пересоздания (запросы шли в старый транспорт)
                    fresh.set_mode(track.ssrc, track.mode)
                if old is not None:
                    self._close_transport(old)
                    self._close_server_transport(old.params["id"])
                self.rebuilds += 1
            except BaseException:
                self._close_transport(fresh)
                self._close_server_transport(params["id"])
                raise

        async def guarded():
            try:
                await run()
            except Exception as error:
                if not self.closed:
                    self._on_error(error)
            finally:
                self._rebuilding = None

        self._rebuilding = asyncio.ensure_future(guarded())

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        for entry in self._pending.values():
            entry["closed"] = True
        self._consumers.clear()
        self._by_consumer_id.clear()
        self._by_ssrc.clear()
        if self._transport is not None:
            self._close_transport(self._transport)
        for transport_id, unsubscribe in list(self._unsubscribers.items()):
            unsubscribe()
        self._unsubscribers.clear()
        for task in list(self._tasks):
            task.cancel()
        self._receiver._session_closed()
