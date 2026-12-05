"""
The MIT License (MIT)

Copyright (c) 2015-present Rapptz; lolka fork

Permission is hereby granted, free of charge, to any person obtaining a
copy of this software and associated documentation files (the "Software"),
to deal in the Software without restriction, including without limitation
the rights to use, copy, modify, merge, publish, distribute, sublicense,
and/or sell copies of the Software, and to permit persons to whom the
Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
DEALINGS IN THE SOFTWARE.
"""

# Внутренний модуль: WebRTC voice-слой для VoiceClient.
# lolka voice использует WebRTC (как клиенты lolka), а не Discord-voice/libsodium.
# Импортируется ЛЕНИВО из voice_client.py, чтобы `import lolka` не тянул зависимости голоса
# до первого VoiceClient. Зависимости голоса входят в основной requirements.txt;
# extra `voice` пустой и оставлен для совместимости.
# Opus-источники (is_opus(): FFmpegOpusAudio) уходят в SFU как есть, без декодирования и
# перекодирования; PCM-источники кодируются один раз libopus из PyAV. Системная libopus
# не нужна. Медиа-примитивы (пейсер, кодер, перехват aiortc) – в lolka/_voice_media.py.

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import threading
from fractions import Fraction
from typing import Any, Callable, Dict, Optional

import aiohttp
import av

from aiortc import MediaStreamTrack
from aiortc.contrib.media import MediaRelay
from aiortc.mediastreams import MediaStreamError

from pymediasoup import Device, AiortcHandler
from pymediasoup.rtp_parameters import RtpCapabilities, RtpParameters
from pymediasoup.models.transport import IceParameters, IceCandidate, DtlsParameters

from ._voice_media import (
    FRAME_BYTES,
    LATE_TICK_SECONDS,
    LEVEL_SILENCE,
    MAX_BURST,
    RESYNC_FRAMES,
    SAMPLE_RATE,
    SAMPLES_PER_FRAME,
    SILENT_FRAMES_SENT,
    SILENT_PACKET,
    EncoderOptions,
    FrameQueue,
    OpusFrame,
    PcmOpusEncoder,
    get_pacer,
    install_sender_hook,
    passthrough_frames,
)
from lolka.player import AudioSource

_log = logging.getLogger('lolka.voice')

# Сколько 20-мс кадров поток-читатель держит наготове (500 мс).
READ_AHEAD_FRAMES = 25
# Сколько ждать завершения потока-читателя перед вызовом after.
AFTER_JOIN_TIMEOUT = 2.0

# Параметры Opus-кодека продюсера: sprop-stereo уходит слушателям (по нему они включают
# стерео), usedtx – мы не шлём пакеты в паузе и тишине.
OPUS_PRODUCER_PARAMETERS = {'sprop-stereo': 1, 'stereo': 1, 'usedtx': 1, 'useinbandfec': 1}


class _End:
    """Сентинел в очереди кадров: источник закончился (или упал с ошибкой)."""

    __slots__ = ('error', 'owner')

    def __init__(self, error: Optional[Exception], owner: '_Playback') -> None:
        self.error = error
        # очередь может переходить к следующему _Playback (replace_source): конец
        # чужого источника не должен останавливать новый
        self.owner = owner


class _EncoderSlot:
    """PCM-энкодер трека: создаётся лениво в потоке-читателе и переживает replace_source."""

    def __init__(self, options: EncoderOptions) -> None:
        self.options = options
        self._encoder: Optional[PcmOpusEncoder] = None
        self._lock = threading.Lock()

    def get(self) -> PcmOpusEncoder:
        with self._lock:
            if self._encoder is None:
                self._encoder = PcmOpusEncoder(self.options)
            return self._encoder

    def flush(self) -> list:
        """Достать хвост энкодера в конце источника; энкодер после этого закрыт, следующему источнику нужен новый."""
        with self._lock:
            encoder, self._encoder = self._encoder, None
        return encoder.flush() if encoder is not None else []


def dispatch_after(pb: '_Playback', error: Optional[Exception]) -> None:
    """Вызвать ``after`` источника в отдельном потоке, когда его читатель вышел (cleanup уже сделан)."""
    after = pb.after
    if after is None:
        return

    def run() -> None:
        # after видит уже освобождённый источник (cleanup идёт в потоке-читателе)
        pb.exited.wait(AFTER_JOIN_TIMEOUT)
        try:
            after(error)
        except Exception:
            _log.exception('ошибка в after-callback')

    threading.Thread(target=run, name='lolka-voice-after', daemon=True).start()


def dispatch_leave(after: Optional[Callable[[Optional[Exception]], Any]]) -> None:
    """Вызвать ``after`` канала (он покинул трансляцию) в отдельном потоке: читателя ждать нечего."""
    if after is None:
        return

    def run() -> None:
        try:
            after(None)
        except Exception:
            _log.exception('ошибка в after-callback')

    threading.Thread(target=run, name='lolka-voice-after', daemon=True).start()


class _Playback:
    """Один проигрываемый источник и поток, который его читает.

    ``AudioSource.read()``/``cleanup()`` блокирующие (ffmpeg-пайп, сеть), поэтому
    читаются в отдельном потоке и складываются в ограниченную очередь уже готовых
    Opus-кадров; ``next_frame()`` трека забирает их, не блокируя event loop.
    Opus-источник (``is_opus()``) не декодируется и не кодируется заново; PCM-источник
    кодируется один раз.
    """

    def __init__(
        self,
        source: AudioSource,
        after: Optional[Callable[[Optional[Exception]], Any]],
        wait_for: Optional['_Playback'] = None,
        frames: Optional[FrameQueue] = None,
        encoder: Optional[_EncoderSlot] = None,
    ) -> None:
        self.source = source
        self.after = after
        self.passthrough = bool(source.is_opus())
        self.encoder = encoder if encoder is not None else _EncoderSlot(EncoderOptions())
        self.queue: FrameQueue = frames if frames is not None else FrameQueue(READ_AHEAD_FRAMES)
        self.delivered = 0
        self.exited = threading.Event()
        self._stop = threading.Event()
        self._cleanup = True
        self._cleaned = False
        self._wait_for = wait_for
        self._thread = threading.Thread(target=self._run, name='lolka-voice-reader', daemon=True)
        self._thread.start()

    def stop(self, cleanup: bool = True) -> None:
        """Попросить поток-читатель выйти; ``cleanup`` — вызвать ``source.cleanup()``."""
        self._cleanup = cleanup
        self._stop.set()
        self.queue.wake()

    def _put(self, item: Any) -> bool:
        return self.queue.put(item, self._stop.is_set)

    def _do_cleanup(self) -> None:
        if self._cleaned:
            return
        self._cleaned = True
        try:
            self.source.cleanup()
        except Exception:
            _log.exception('error while cleaning up the audio source')

    def _wait_prev(self) -> bool:
        """Дождаться выхода предыдущего читателя; ``False`` — нас остановили."""
        prev, self._wait_for = self._wait_for, None
        if prev is None:
            return True
        # Предыдущий читатель мог читать тот же канал (источник-обёртка):
        # два потока на один пайп недопустимы, ждём его выхода.
        while not prev.exited.wait(0.05):
            if self._stop.is_set():
                # cleanup не должен идти параллельно с read() старого потока
                # Замещённый читатель (cleanup=False) ждёт без таймаута: иначе в
                # цепочке A->B->C при зависшем read() у A читатель C начнёт
                # читать параллельно с A.
                prev.exited.wait(AFTER_JOIN_TIMEOUT if self._cleanup else None)
                return False
        return not self._stop.is_set()

    def _put_frames(self, frames: Any) -> bool:
        for frame in frames:
            if not self._put(frame):
                return False
        return True

    def _put_pcm(self, pcm: bytes) -> bool:
        """Нарезать PCM на 20-мс кадры (последний дополнить тишиной) и закодировать."""
        encoder = self.encoder.get()
        for i in range(0, len(pcm), FRAME_BYTES):
            piece = bytes(pcm[i : i + FRAME_BYTES])
            if len(piece) < FRAME_BYTES:
                piece += b'\x00' * (FRAME_BYTES - len(piece))
            if not self._put_frames(encoder.encode(piece)):
                return False
        return True

    def _run(self) -> None:
        try:
            if not self._wait_prev():
                return
            while not self._stop.is_set():
                try:
                    data = self.source.read()
                    if data:
                        if self.passthrough:
                            ok = self._put_frames(passthrough_frames(data))
                        else:
                            ok = self._put_pcm(data)
                        if not ok:
                            return
                        continue
                    if not self.passthrough:
                        # хвост задержки энкодера
                        if not self._put_frames(self.encoder.flush()):
                            return
                except Exception as exc:
                    end = _End(exc, self)
                else:
                    # источник мог закончиться из-за ошибки (умер ffmpeg): её видит after, как у AudioPlayer
                    error = getattr(self.source, '_current_error', None)
                    end = _End(error if isinstance(error, Exception) else None, self)
                if self._stop.is_set():
                    return
                # cleanup строго до after: обе стороны (after и cleanup) видят
                # источник уже освобождённым.
                self._do_cleanup()
                self._put(end)
                return
        except Exception as exc:
            _log.exception('voice: reader thread failed')
            self._do_cleanup()
            self._put(_End(exc, self))
        finally:
            if self._cleanup and not self._cleaned:
                self._do_cleanup()
            self.exited.set()


class SourceAudioTrack(MediaStreamTrack):
    """Постоянный исходящий аудио-трек для aiortc.

    Отдаёт готовые Opus-кадры из активного :class:`AudioSource` через
    :meth:`next_frame` (его вызывает перехваченный ``RTCRtpSender``, см.
    ``install_sender_hook``). Когда ничего не играет, на паузе и в тишине – ни одного
    пакета. :meth:`set_source` переключает источник без пересоздания трека/producer,
    поэтому play()/stop()/смена source дешёвые.

    Чтение источника идёт в отдельном потоке, ``after`` вызывается тоже вне
    event loop (как у upstream, где это поток плеера). Все методы управления
    потокобезопасны и могут вызываться из любого потока, в том числе из ``after``.
    """

    kind = 'audio'

    def __init__(self) -> None:
        super().__init__()
        self._lock = threading.RLock()
        self._playback: Optional[_Playback] = None
        self._paused = False
        self._played_samples = 0
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._wake: Optional[asyncio.Event] = None
        # пейсинг: _sent – сколько сэмплов отправлено (с учётом пропусков во времени),
        # due – сколько «положено» по часам пейсера
        self._sent = 0
        self._realign = True
        self._burst_samples = 0
        self._burst_counted = False
        self._silent_run = 0
        # сколько тихих кадров ещё надо отправить после нетихого, когда источник замолчал
        self._tail_left = 0
        # подписка на трансляцию (AudioBroadcast), см. subscribe()
        self._tap: Optional[Any] = None
        # сколько вызовов next_frame() сейчас внутри и на каком тике пейсера был последний
        self._pulling = 0
        self._last_pull_tick = -100
        self.packets_sent = 0
        self.bytes_sent = 0
        self.underruns = 0
        self.late_ticks = 0
        self.bursts = 0
        self.resyncs = 0
        self.silent_skipped = 0

    def _notify(self) -> None:
        loop, wake = self._loop, self._wake
        if loop is None or wake is None:
            return
        try:
            loop.call_soon_threadsafe(wake.set)
        except RuntimeError:  # loop закрыт
            pass

    def set_source(
        self,
        source: AudioSource,
        after: Optional[Callable[[Optional[Exception]], Any]] = None,
        encoder_options: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Начать проигрывать ``source``; текущий источник (если есть) останавливается.

        ``encoder_options`` – параметры кодирования PCM-источника (``application``,
        ``bitrate``, ``fec``, ``expected_packet_loss``, ``bandwidth``); Opus-источнику они не нужны.
        """
        slot = _EncoderSlot(EncoderOptions.from_dict(encoder_options))
        with self._lock:
            self.leave_broadcast()
            old = self._playback
            self._playback = _Playback(source, after, wait_for=old, encoder=slot)
            self._paused = False
            self._played_samples = 0
            if old is not None:
                old.stop(cleanup=True)
        self._notify()
        if old is not None:
            self._dispatch_after(old, None)

    def replace_source(self, source: AudioSource) -> None:
        """Подменить источник «на лету».

        Без ``cleanup()`` прежнего источника (его может оборачивать новый, как в
        ``vc.source = PCMVolumeTransformer(vc.source)``), с сохранением ``after``,
        паузы и счётчика кадров. Прочитанные вперёд кадры прежнего источника доигрываются
        (они уже в Opus; теряется максимум кадр, который читался в момент подмены), энкодер
        переиспользуется. Новый читатель стартует, только когда прежний вышел из своего
        последнего ``read()``.
        """
        with self._lock:
            if self._tap is not None:
                raise ValueError('the client plays a broadcast, change AudioBroadcast.source')
            old = self._playback
            if old is None:
                raise ValueError('the client is not playing anything')
            # прочитанные вперёд кадры прежнего читателя переходят новому
            self._playback = _Playback(source, old.after, wait_for=old, frames=old.queue, encoder=old.encoder)
            old.stop(cleanup=False)

    @property
    def source(self) -> Optional[AudioSource]:
        tap = self._tap
        if tap is not None:
            return tap.station.source
        pb = self._playback
        return pb.source if pb is not None else None

    @property
    def is_playing(self) -> bool:
        tap = self._tap
        if tap is not None:
            return tap.station.is_playing() and not self._paused
        return self._playback is not None and not self._paused

    @property
    def is_paused(self) -> bool:
        tap = self._tap
        if tap is not None:
            return self._paused or tap.station.is_paused()
        return self._playback is not None and self._paused

    @property
    def played_frames(self) -> int:
        """Number of 20 ms frames of the current source taken from it (silence that is not sent included)."""
        tap = self._tap
        if tap is not None:
            return tap.station.played_frames
        return self._played_samples // SAMPLES_PER_FRAME

    @property
    def broadcast(self) -> Optional[Any]:
        """The :class:`AudioBroadcast` this track is subscribed to, if any."""
        tap = self._tap
        return tap.station.owner if tap is not None else None

    @property
    def sending(self) -> bool:
        """Whether the sender of the room is pulling frames right now (the transport is up)."""
        if self._pulling > 0:
            return True
        loop = self._loop
        if loop is None:
            return False
        return get_pacer(loop).fired - self._last_pull_tick <= 2

    def subscribe(self, station: Any, owner: Any, after: Optional[Callable[[Optional[Exception]], Any]]) -> None:
        """Play the broadcast of ``station`` instead of the current source or broadcast.

        The previous solo source (with its ``after``) or the previous subscription (with its ``after``)
        is dropped. ``owner`` is the :class:`VoiceClient`; its loop must be the loop of the station.
        """
        with self._lock:
            station.bind(owner.loop)
            old = self._playback
            old_tap, self._tap = self._tap, None
            self._playback = None
            if old is not None:
                old.stop(cleanup=True)
            if old_tap is not None:
                old_tap.station.detach(old_tap)
            self._paused = False
            self._tap = station.attach(self, owner, after)
        self._notify()
        if old is not None:
            self._dispatch_after(old, None)
        if old_tap is not None:
            dispatch_leave(old_tap.after)

    def leave_broadcast(self) -> None:
        """Leave the broadcast, if subscribed: the tail of silence goes out and the ``after`` of the channel is called."""
        with self._lock:
            tap, self._tap = self._tap, None
            if tap is None:
                return
            self._paused = False
            tap.station.detach(tap)
        self._notify()
        dispatch_leave(tap.after)

    def stop_source(self) -> None:
        """Stop the current source (or leave the broadcast) and call its ``after`` callback."""
        if self._tap is not None:
            self.leave_broadcast()
            return
        with self._lock:
            pb = self._playback
        if pb is not None:
            self._end(pb, None)

    def pause(self) -> None:
        with self._lock:
            self._paused = True
        self._notify()

    def resume(self) -> None:
        with self._lock:
            tap = self._tap
            if tap is not None:
                # после паузы канал играет с текущего места трансляции, пропущенное не догоняется
                tap.seek_head()
            self._paused = False
        self._notify()

    def stop(self) -> None:
        """Ничего не делает: трек живёт дольше одной WebRTC-сессии.

        aiortc при закрытии транспорта сам вызывает ``track.stop()`` у sender'а, а на
        завершённом треке новая сессия уже не сможет сделать ``produce`` ("track ended").
        Трек переносится в новую сессию при смене голосового сервера, поэтому завершает
        его только владелец — через :meth:`end`.
        """

    def end(self) -> None:
        """Окончательно завершить трек (сессия закрывается без переноса трека)."""
        self.leave_broadcast()
        super().stop()
        self._notify()

    def reset_clock(self) -> None:
        """Сбросить отсчёт темпа кадров (трек переносится в новую сессию).

        Новый sender получает новый SSRC и начало отсчёта; пейсер выровняется по часам
        при следующем кадре.
        """
        self._realign = True

    def stats(self) -> Dict[str, int]:
        """Счётчики отправки (пейсер, тишина, недогрузка)."""
        tap = self._tap
        return {
            'packets_sent': self.packets_sent,
            'bytes_sent': self.bytes_sent,
            'underruns': self.underruns,
            'late_ticks': self.late_ticks,
            'bursts': self.bursts,
            'resyncs': self.resyncs,
            'silent_skipped': self.silent_skipped,
            'broadcast': tap is not None,
            'broadcast_skipped': tap.skipped if tap is not None else 0,
        }

    def _end(self, pb: _Playback, error: Optional[Exception]) -> None:
        with self._lock:
            if self._playback is not pb:
                return
            self._playback = None
            self._paused = False
            pb.stop(cleanup=True)
        self._notify()
        self._dispatch_after(pb, error)

    @staticmethod
    def _dispatch_after(pb: _Playback, error: Optional[Exception]) -> None:
        dispatch_after(pb, error)

    async def _wait_tick(self, pacer: Any) -> None:
        late = await pacer.wait()
        if late > LATE_TICK_SECONDS:
            self.late_ticks += 1

    async def next_frame(self) -> OpusFrame:
        """Следующий Opus-кадр к отправке, строго в темпе 20 мс.

        Ждёт без таймеров, пока есть что слать и нет паузы; тишину после
        ``SILENT_FRAMES_SENT`` кадров подряд не отдаёт, но время для неё идёт.
        ``MediaStreamError`` – трек завершён.
        """
        self._pulling += 1
        try:
            return await self._pull_frame()
        finally:
            self._pulling -= 1
            loop = self._loop
            if loop is not None:
                self._last_pull_tick = get_pacer(loop).fired

    async def _tap_frame(self, tap: Any, pacer: Any) -> Optional[OpusFrame]:
        """Кадр трансляции для этой комнаты: часы станции, своё RTP-состояние, хвост и тишина.

        ``None`` – кадра сейчас нет (или тихий кадр пропущен), нужно перечитать состояние.
        Кадр станции не меняется: наружу уходит новый ``OpusFrame`` с тем же payload.
        """
        if self._realign:
            self._realign = False
            self._burst_samples = 0
            self._burst_counted = False
            self._silent_run = 0
            self._tail_left = 0
        if self._burst_samples >= MAX_BURST * SAMPLES_PER_FRAME:
            self._burst_samples = 0
            self._burst_counted = False
            await self._wait_tick(pacer)
            return None
        frame = tap.take()
        if frame is None:
            self._burst_samples = 0
            self._burst_counted = False
            await self._wait_tick(pacer)
            return None
        if tap.offset is None:
            due = pacer.tick() * SAMPLES_PER_FRAME
            tap.offset = max(self._sent, due - SAMPLES_PER_FRAME) - frame.timestamp
        ts = frame.timestamp + tap.offset
        if ts < self._sent:
            tap.offset += self._sent - ts
            ts = self._sent
        self._sent = ts + frame.samples
        if frame.silent:
            self._silent_run += 1
            self._tail_left = max(0, SILENT_FRAMES_SENT - self._silent_run)
            if self._silent_run > SILENT_FRAMES_SENT:
                self.silent_skipped += 1
                return None
        else:
            self._silent_run = 0
            self._tail_left = SILENT_FRAMES_SENT
        self.packets_sent += 1
        self.bytes_sent += len(frame.payload)
        self._burst_samples += frame.samples
        if self._burst_samples - frame.samples >= SAMPLES_PER_FRAME and not self._burst_counted:
            self._burst_counted = True
            self.bursts += 1
        return OpusFrame(frame.payload, frame.samples, frame.level_dbov, frame.silent, ts)

    async def _pull_frame(self) -> OpusFrame:
        if self._loop is None:
            self._loop = asyncio.get_running_loop()
            self._wake = asyncio.Event()
            self._wake.set()
        wake = self._wake
        assert wake is not None
        pacer = get_pacer(self._loop)
        while True:
            if self.readyState == 'ended':
                raise MediaStreamError
            wake.clear()
            with self._lock:
                pb = self._playback
                paused = self._paused
                tap = self._tap
            if tap is not None and not paused and (tap.station.publishing or tap.pending):
                frame = await self._tap_frame(tap, pacer)
                if frame is None:
                    continue
                return frame
            active = pb is not None and not paused
            if active:
                tail = False
            elif self._tail_left > 0:
                # источник замолчал: хвост из тихих кадров, как у Discord, потом тишина в эфире
                tail = True
            else:
                # idle и пауза: ни таймеров, ни пакетов
                self._realign = True
                await wake.wait()
                continue

            due = pacer.tick() * SAMPLES_PER_FRAME
            if self._realign:
                self._realign = False
                self._sent = max(self._sent, due)
                self._burst_samples = 0
                self._burst_counted = False
                self._silent_run = 0
                self._tail_left = 0
            if self._sent >= due:
                self._burst_samples = 0
                self._burst_counted = False
                await self._wait_tick(pacer)
                continue
            if due - self._sent > RESYNC_FRAMES * SAMPLES_PER_FRAME:
                self._sent = due - SAMPLES_PER_FRAME
                self.resyncs += 1
            if self._burst_samples >= MAX_BURST * SAMPLES_PER_FRAME:
                self._burst_samples = 0
                self._burst_counted = False
                await self._wait_tick(pacer)
                continue

            if tail:
                frame = OpusFrame(SILENT_PACKET, SAMPLES_PER_FRAME, LEVEL_SILENCE, True)
                self._tail_left -= 1
            else:
                assert pb is not None
                item = pb.queue.get_nowait()
                if item is None:
                    if not pb.delivered and self._tail_left > 0:
                        # новый источник ещё прогревается (stop(); play(next)): хвост тишины предыдущего
                        frame = OpusFrame(SILENT_PACKET, SAMPLES_PER_FRAME, LEVEL_SILENCE, True)
                        self._tail_left -= 1
                    else:
                        # очередь пуста (читатель не успел): пропуск во времени
                        if pb.delivered:
                            self.underruns += 1
                        self._sent = max(self._sent, due)
                        continue
                elif isinstance(item, _End):
                    if item.owner is pb:
                        self._end(pb, item.error)
                    continue
                else:
                    pb.delivered += 1
                    self._played_samples += item.samples
                    frame = item
            frame.timestamp = self._sent
            self._sent += frame.samples
            if frame.silent:
                self._silent_run += 1
                self._tail_left = max(0, SILENT_FRAMES_SENT - self._silent_run)
                if self._silent_run > SILENT_FRAMES_SENT:
                    self.silent_skipped += 1
                    continue
            else:
                self._silent_run = 0
                self._tail_left = SILENT_FRAMES_SENT
            self.packets_sent += 1
            self.bytes_sent += len(frame.payload)
            self._burst_samples += frame.samples
            if self._burst_samples - frame.samples >= SAMPLES_PER_FRAME and not self._burst_counted:
                self._burst_counted = True
                self.bursts += 1
            return frame

    async def recv(self) -> 'av.Packet':
        """Фолбэк для aiortc без перехвата кодирования: готовый Opus как ``av.Packet`` (без audio level)."""
        frame = await self.next_frame()
        packet = av.Packet(frame.payload)
        packet.pts = frame.timestamp
        packet.time_base = Fraction(1, SAMPLE_RATE)
        return packet


class Signaling:
    """JSON-RPC поверх WebSocket к голосовому серверу.

    Форматы:
      request:      {id, method, data}
      response:     {id, response: true, data} | {id, response: true, error}
      notification: {notification: true, method, data}

    Нотификации обрабатываются отдельными задачами: обработчик вправе слать свои
    запросы, ответы на которые читает тот же цикл чтения.
    """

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
            await self._on_notification(method, data)
        except asyncio.CancelledError:
            raise
        except Exception:
            _log.exception('ошибка обработки нотификации %s', method)

    async def _read_loop(self) -> None:
        assert self._ws is not None
        cancelled = False
        try:
            async for msg in self._ws:
                if msg.type != aiohttp.WSMsgType.TEXT:
                    continue
                obj = msg.json()
                if obj.get('response'):
                    fut = self._pending.pop(obj.get('id'), None)
                    if fut is not None and not fut.done():
                        err = obj.get('error')
                        if err:
                            fut.set_exception(RuntimeError(str(err)))
                        else:
                            fut.set_result(obj.get('data') or {})
                elif obj.get('notification'):
                    task = asyncio.ensure_future(
                        self._handle_notification(
                            obj.get('method'), obj.get('data') or {}
                        )
                    )
                    self._tasks.add(task)
                    task.add_done_callback(self._tasks.discard)
        except asyncio.CancelledError:
            cancelled = True
            raise
        except Exception:
            if not self._closed:
                _log.exception('сигналинг: обрыв чтения')
        finally:
            for fut in self._pending.values():
                if not fut.done():
                    fut.set_exception(ConnectionError('signaling closed'))
            self._pending.clear()
            if not cancelled and not self._closed and self._on_disconnect is not None:
                try:
                    self._on_disconnect()
                except Exception:
                    _log.exception('ошибка в on_disconnect сигналинга')

    async def request(
        self, method: str, data: Optional[dict] = None, timeout: Optional[float] = None
    ) -> dict:
        assert self._ws is not None
        rid = self._next_id
        self._next_id += 1
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[rid] = fut
        try:
            await self._ws.send_json({'id': rid, 'method': method, 'data': data or {}})
            return await asyncio.wait_for(
                fut, timeout=self._request_timeout if timeout is None else timeout
            )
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


_hook_warned = False
_DEVICE_CACHE_SIZE = 8
_device_cache: Dict[str, Device] = {}


async def _load_device(caps: dict) -> Device:
    """Загруженный Device для router caps; кэш избавляет от временного RTCPeerConnection на каждый вход."""
    key = hashlib.sha1(json.dumps(caps, sort_keys=True, default=str).encode()).hexdigest()
    device = _device_cache.get(key)
    if device is None:
        device = Device(handlerFactory=AiortcHandler.createFactory())
        await device.load(routerRtpCapabilities=RtpCapabilities(**caps))
        if len(_device_cache) >= _DEVICE_CACHE_SIZE:
            _device_cache.pop(next(iter(_device_cache)))
        _device_cache[key] = device
    return device


def _opus_producer_parameters(rtp_parameters: Any) -> dict:
    """rtpParameters продюсера для сервера: Opus со stereo/DTX/FEC (числами, как в mediasoup-client)."""
    data = rtp_parameters.model_dump(exclude_none=True)
    for codec in data.get('codecs', []):
        if str(codec.get('mimeType', '')).lower() == 'audio/opus':
            codec.setdefault('parameters', {}).update(OPUS_PRODUCER_PARAMETERS)
    return data


class VoiceConnection:
    """Один сеанс WebRTC-войса: сигналинг, транспорты, producer, consumers.

    Инкапсулирует всю низкоуровневую механику; :class:`~lolka.VoiceClient` —
    тонкий фасад поверх этого класса.

    ``on_closed(reason)`` вызывается, когда сессия закончилась не по инициативе
    владельца: ``"kicked"`` (сервер выкинул пира из комнаты — например, при
    переезде в другой канал) или ``"disconnected"`` (оборвался сигналинг). Трек
    исходящего звука при этом остаётся живым — что с ним делать, решает владелец.
    ``on_track_ended(producer_id)`` — producer участника закрылся.
    """

    def __init__(
        self,
        endpoint: str,
        token: str,
        on_receive_track: Optional[Callable] = None,
        out_track: Optional[SourceAudioTrack] = None,
        on_closed: Optional[Callable[[str], Any]] = None,
        on_track_ended: Optional[Callable[[str], Any]] = None,
        request_timeout: float = 15.0,
        receive: bool = False,
    ) -> None:
        self._endpoint = endpoint
        self._token = token
        self._on_receive_track = on_receive_track
        self._on_closed = on_closed
        self._on_track_ended = on_track_ended
        self._request_timeout = request_timeout

        self.signaling: Optional[Signaling] = None
        self.device: Optional[Device] = None
        self.send_transport = None
        self.recv_transport = None
        self.producer = None
        # out_track можно передать из прежней сессии (смена голосового сервера) —
        # тогда текущее воспроизведение продолжится в новой.
        self.out_track: Optional[SourceAudioTrack] = out_track
        self._send_connected = asyncio.Event()
        self._recv_connected = asyncio.Event()
        self.consumers: Dict[str, Any] = {}  # producerId -> consumer
        self._consumer_producers: Dict[str, str] = {}  # consumerId -> producerId
        self._consuming: set = set()
        self._closed_producers: set = set()
        self._closed_consumers: set = set()
        self._pending_close: Optional[str] = None
        self._started = False
        self._close_notified = False
        self._closed = False
        # Приём чужого звука включается только по запросу (on_receive_track, запись):
        # без него нет recv-транспорта, consume и декодирования.
        self._receive_wanted = receive
        self._receiving = False
        self._receive_lock = asyncio.Lock()
        self._tasks: set = set()

    @property
    def receiving(self) -> bool:
        """Включён ли приём чужого звука (создан recv-транспорт)."""
        return self._receiving

    def stats(self) -> Dict[str, Any]:
        """Счётчики исходящего потока, ``receiving`` и число consumers."""
        data: Dict[str, Any] = dict(self.out_track.stats()) if self.out_track is not None else {}
        data['receiving'] = self._receiving
        data['consumers'] = len(self.consumers)
        return data

    def request_receive(self) -> None:
        """Включить приём чужого звука (идемпотентно); вызывать из потока event loop.

        Приём, однажды включённый, остаётся до конца сессии: на сервере нельзя закрыть consumer.
        """
        self._receive_wanted = True
        if self._started and not self._closed and not self._receiving:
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
                _log.exception('voice: failed to enable receiving')

    def _signaling_url(self) -> str:
        ep = self._endpoint or ''
        if '://' not in ep:
            ep = 'ws://' + ep
        sep = '&' if '?' in ep else '?'
        return f'{ep}{sep}token={self._token}'

    async def _request(self, method: str, data: Optional[dict] = None) -> dict:
        sig = self.signaling
        if sig is None:
            raise ConnectionError('signaling closed')
        return await sig.request(method, data, timeout=self._request_timeout)

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError('voice connection was closed while starting')

    async def start(self) -> None:
        try:
            await self._start()
        except BaseException as exc:
            # Любой сбой (в том числе закрытие во время старта): добиваем всё, что
            # успело подняться — сигналинг, транспорты, «призрачный» пир в SFU.
            closed_meanwhile = self._closed
            self._closed = True
            await self._cleanup()
            if closed_meanwhile and isinstance(exc, Exception):
                if not isinstance(exc, RuntimeError):
                    raise RuntimeError(
                        'voice connection was closed while starting'
                    ) from exc
            raise
        self._started = True
        pending, self._pending_close = self._pending_close, None
        if pending is not None:
            self._notify_closed(pending)

    async def _start(self) -> None:
        self.signaling = Signaling(
            self._signaling_url(),
            self._on_notification,
            on_disconnect=lambda: self._notify_closed('disconnected'),
            request_timeout=self._request_timeout,
        )
        await self.signaling.connect()
        self._check_open()

        caps = await self._request('getRouterRtpCapabilities', {})
        self._check_open()
        self.device = await _load_device(caps)
        self._check_open()

        await self._create_send_transport()
        self._check_open()

        if self.out_track is None:
            self.out_track = SourceAudioTrack()
        else:
            self.out_track.reset_clock()
        self.producer = await self.send_transport.produce(
            track=self.out_track,
            stopTracks=False,
            appData={'source': 'mic'},
        )
        self._check_open()
        _log.debug('voice: producer создан id=%s', self.producer.id)

        sender = getattr(self.producer, 'rtpSender', None) or self._find_sender(self.out_track)
        if not install_sender_hook(sender, self.out_track):
            global _hook_warned
            if not _hook_warned:
                _hook_warned = True
                _log.warning('voice: this aiortc has no sender hook, sending Opus via av.Packet without audio level')

        if self._receive_wanted:
            await self.enable_receive()

    async def enable_receive(self) -> None:
        """Включить приём: recv-транспорт, getProducers, consume всех аудио-продюсеров. Идемпотентно."""
        async with self._receive_lock:
            if self._receiving or self._closed:
                return
            await self._create_recv_transport()
            self._check_open()
            self._receiving = True
        res = await self._request('getProducers', {})
        self._check_open()
        for p in res.get('producers', []):
            await self._consume(p['producerId'], p.get('userId'), p.get('kind'))
            self._check_open()

    async def _create_send_transport(self) -> None:
        params = await self._request('createWebRtcTransport', {'direction': 'send', 'bwe': False})
        self._check_open()
        # iceServers=[]: ICE-lite mediasoup не нужен STUN, иначе aiortc ходит в stun.l.google.com
        self.send_transport = self.device.createSendTransport(
            id=params['id'],
            iceParameters=IceParameters(**params['iceParameters']),
            iceCandidates=[IceCandidate(**c) for c in params['iceCandidates']],
            dtlsParameters=DtlsParameters(**params['dtlsParameters']),
            sctpParameters=None,
            iceServers=[],
        )

        @self.send_transport.on('connect')
        async def _on_connect(dtlsParameters):
            await self._request(
                'connectTransport',
                {
                    'transportId': self.send_transport.id,
                    'dtlsParameters': dtlsParameters.model_dump(exclude_none=True),
                },
            )
            self._send_connected.set()

        @self.send_transport.on('produce')
        async def _on_produce(kind, rtpParameters, appData):
            # ждём подтверждения connectTransport, иначе produce может уйти раньше
            # sender уже создан: перехватываем кодирование до того, как он начнёт читать трек
            install_sender_hook(self._find_sender(self.out_track), self.out_track)
            await self._send_connected.wait()
            res = await self._request(
                'produce',
                {
                    'transportId': self.send_transport.id,
                    'kind': kind,
                    'rtpParameters': _opus_producer_parameters(rtpParameters),
                    'appData': appData or {},
                },
            )
            return res['id']

    def _find_sender(self, track: Any) -> Any:
        try:
            for sender in self.send_transport._handler.pc.getSenders():
                if sender.track is track:
                    return sender
        except Exception:
            pass
        return None

    async def _create_recv_transport(self) -> None:
        params = await self._request('createWebRtcTransport', {'direction': 'recv', 'bwe': False})
        self._check_open()
        self.recv_transport = self.device.createRecvTransport(
            id=params['id'],
            iceParameters=IceParameters(**params['iceParameters']),
            iceCandidates=[IceCandidate(**c) for c in params['iceCandidates']],
            dtlsParameters=DtlsParameters(**params['dtlsParameters']),
            sctpParameters=None,
            iceServers=[],
        )

        @self.recv_transport.on('connect')
        async def _on_connect(dtlsParameters):
            await self._request(
                'connectTransport',
                {
                    'transportId': self.recv_transport.id,
                    'dtlsParameters': dtlsParameters.model_dump(exclude_none=True),
                },
            )
            self._recv_connected.set()

    async def _consume(self, producer_id: str, user_id: Any, kind: Any) -> None:
        # Бот слушает только голос: видео-продюсеры (камера и т.п.) не потребляем,
        # иначе aiortc зря декодирует видеопоток.
        if kind != 'audio' or not producer_id:
            return
        if (
            self._closed
            or self.recv_transport is None
            or self.device is None
            or producer_id in self.consumers
            or producer_id in self._consuming
        ):
            return
        # регистрируем синхронно, до первого await: producerClosed, пришедший
        # посреди consume, увидит, что producer «в работе»
        self._consuming.add(producer_id)
        try:
            res = await self._request(
                'consume',
                {
                    'transportId': self.recv_transport.id,
                    'producerId': producer_id,
                    'rtpCapabilities': self.device.rtpCapabilities.model_dump(
                        exclude_none=True
                    ),
                },
            )
            if res.get('kind') != 'audio':
                return
            consumer = await self.recv_transport.consume(
                id=res['id'],
                producerId=res['producerId'],
                kind=res['kind'],
                rtpParameters=RtpParameters(**res['rtpParameters']),
            )
            if (
                self._closed
                or producer_id in self._closed_producers
                or consumer.id in self._closed_consumers
            ):
                await consumer.close()
                return
            self.consumers[producer_id] = consumer
            self._consumer_producers[consumer.id] = producer_id
            await self._request('resumeConsumer', {'consumerId': consumer.id})
            if self.consumers.get(producer_id) is not consumer:
                return  # закрыт, пока шёл resume
            _log.debug(
                'voice: consume producer=%s user=%s kind=%s', producer_id, user_id, kind
            )
            if self._on_receive_track is not None:
                try:
                    self._on_receive_track(consumer.track, user_id, producer_id)
                except Exception:
                    _log.exception('ошибка on_receive_track')
        except Exception:
            _log.exception('voice: ошибка consume producer=%s', producer_id)
        finally:
            self._consuming.discard(producer_id)
            self._closed_producers.discard(producer_id)
            if not self._consuming:
                self._closed_consumers.clear()

    async def _drop_consumer(self, producer_id: Optional[str]) -> None:
        """Producer участника закрылся: закрываем consumer, сообщаем владельцу."""
        if not producer_id:
            return
        if producer_id in self._consuming:
            self._closed_producers.add(producer_id)
        consumer = self.consumers.pop(producer_id, None)
        if consumer is None:
            return
        self._consumer_producers.pop(consumer.id, None)
        try:
            await consumer.close()
        except Exception:
            _log.exception('voice: ошибка закрытия consumer producer=%s', producer_id)
        if self._on_track_ended is not None:
            try:
                self._on_track_ended(producer_id)
            except Exception:
                _log.exception('ошибка on_track_ended')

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
                _log.exception('ошибка on_closed')

    async def _on_notification(self, method: str, data: dict) -> None:
        _log.debug('voice: нотификация %s %s', method, data)
        if method == 'newProducer':
            if not self._receiving:
                return
            await self._consume(
                data.get('producerId'), data.get('userId'), data.get('kind')
            )
        elif method == 'producerClosed':
            await self._drop_consumer(data.get('producerId'))
        elif method == 'consumerClosed':
            consumer_id = data.get('consumerId')
            producer_id = self._consumer_producers.get(consumer_id)
            if producer_id is None and self._consuming and consumer_id:
                # consumer ещё создаётся (recv_transport.consume): закроем после
                self._closed_consumers.add(consumer_id)
            await self._drop_consumer(producer_id)
        elif method == 'kicked':
            self._notify_closed('kicked')

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        await self._cleanup()

    async def _cleanup(self) -> None:
        """Освобождает всё, что успело подняться; безопасно вызывать повторно."""
        for task in list(self._tasks):
            task.cancel()
        consumers = list(self.consumers.values())
        self.consumers.clear()
        self._consumer_producers.clear()
        if self.out_track is not None:
            self.out_track.stop_source()
        for consumer in consumers:
            try:
                await consumer.close()
            except Exception:
                pass
        for tr in (self.send_transport, self.recv_transport):
            if tr is not None:
                try:
                    await tr.close()
                except Exception:
                    pass
        self.send_transport = None
        self.recv_transport = None
        # Трек всё ещё наш (его не забрали в новую сессию) — завершаем окончательно.
        if self.out_track is not None:
            self.out_track.end()
        signaling, self.signaling = self.signaling, None
        if signaling is not None:
            try:
                await signaling.close()
            except Exception:
                pass


async def drain_track(track: MediaStreamTrack) -> None:
    """Read and discard frames until the track ends.

    aiortc keeps every decoded frame of a received track in an unbounded queue
    until it is read; draining keeps memory flat when nobody consumes the track.
    """
    while True:
        try:
            await track.recv()
        except MediaStreamError:
            return
