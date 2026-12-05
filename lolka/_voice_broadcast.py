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


# Внутренний модуль: станция трансляции – один источник, одно чтение и кодирование, кадры
# раздаются во все подписанные комнаты (AudioBroadcast, VoiceClient.play(broadcast)).
# Станция – только данные и часы: ни aiortc, ни AudioSource она не трогает (их читает
# поток-читатель _Playback), наружу идут лишь after источника и смена статуса. Отправитель
# комнаты (SourceAudioTrack._tap_frame) читает кольцо кадров после станции в том же тике.

from __future__ import annotations

import asyncio
import logging
import threading
from typing import Any, Callable, Dict, List, Optional

from lolka.errors import ClientException
from lolka.player import AudioSource

from ._voice_impl import _EncoderSlot, _End, _Playback, dispatch_after
from ._voice_media import (
    MAX_BURST,
    RESYNC_FRAMES,
    SAMPLES_PER_FRAME,
    START_FRAMES,
    EncoderOptions,
    FrameRing,
    RingTap,
    get_pacer,
)

_log = logging.getLogger('lolka.voice')

NO_SUBSCRIBER_MODES = ('pause', 'play')


class BroadcastTap(RingTap):
    """Подписка одной комнаты на станцию: курсор в кольце, смещение timestamp, после-вызов канала."""

    __slots__ = ('station', 'track', 'owner', 'after', 'offset')

    def __init__(
        self,
        station: 'Station',
        track: Any,
        owner: Any,
        after: Optional[Callable[[Optional[Exception]], Any]],
    ) -> None:
        super().__init__(station._ring)
        self.station = station
        self.track = track
        self.owner = owner
        self.after = after
        #: ``ts = frame.timestamp + offset``; считается на первом кадре после подписки
        self.offset: Optional[int] = None

    @property
    def active(self) -> bool:
        """Канал не на своей паузе и его отправитель реально работает."""
        return not self.track._paused and self.track.sending


class Station:
    """Источник трансляции: поток-читатель, часы, кольцо кадров, подписки и статус.

    Статус: ``idle`` (нет источника), ``buffering`` (источник прогревается), ``playing``,
    ``paused`` (ручная пауза), ``autopaused`` (нет активных подписчиков, ``no_subscriber='pause'``).
    Все методы потокобезопасны; ``on_tick`` вызывает пейсер в потоке loop.
    """

    def __init__(self, owner: Any, no_subscriber: str = 'pause') -> None:
        self.owner = owner
        self.no_subscriber = no_subscriber
        self._lock = threading.RLock()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._driving = False
        self._playback: Optional[_Playback] = None
        self._paused = False
        self._status = 'idle'
        self._ring = FrameRing()
        self._taps: List[BroadcastTap] = []
        self._sent = 0
        self._realign = True
        self._played_samples = 0
        self.frames_published = 0
        self.underruns = 0
        self.resyncs = 0

    # состояние

    @property
    def source(self) -> Optional[AudioSource]:
        pb = self._playback
        return pb.source if pb is not None else None

    @property
    def publishing(self) -> bool:
        return self._status == 'playing'

    @property
    def played_frames(self) -> int:
        return self._played_samples // SAMPLES_PER_FRAME

    def is_playing(self) -> bool:
        return self._playback is not None and not self._paused

    def is_paused(self) -> bool:
        return self._playback is not None and self._paused

    @property
    def voice_clients(self) -> List[Any]:
        with self._lock:
            return [tap.owner for tap in self._taps]

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            pb = self._playback
            return {
                'status': self._status,
                'subscribers': len(self._taps),
                'active_subscribers': sum(1 for tap in self._taps if tap.active),
                'frames_published': self.frames_published,
                'underruns': self.underruns,
                'resyncs': self.resyncs,
                'queued_frames': len(pb.queue) if pb is not None else 0,
            }

    def _set_status(self, status: str) -> None:
        if self._status == status:
            return
        self._status = status
        self._wake_taps()

    def _autopause_if_unheard(self) -> None:
        """Без подписчиков при ``no_subscriber='pause'`` играющая станция стоит на автопаузе (под lock)."""
        if self._playback is not None and not self._paused and not self._taps and self.no_subscriber == 'pause':
            self._realign = True
            self._set_status('autopaused')

    def _wake_taps(self) -> None:
        for tap in list(self._taps):
            tap.track._notify()

    # привязка к loop и драйвер пейсера

    def bind(self, loop: asyncio.AbstractEventLoop) -> None:
        """Привязать станцию к loop первого подписчика; подписка с другим loop – ``ClientException``."""
        with self._lock:
            if self._loop is loop:
                return
            if self._loop is not None and not self._loop.is_closed():
                raise ClientException('the broadcast is bound to another event loop')
            self._loop = loop
            self._driving = False
        self._request_sync()

    def _request_sync(self) -> None:
        loop = self._loop
        if loop is None:
            return
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is loop:
            self._sync_driver()
            return
        try:
            loop.call_soon_threadsafe(self._sync_driver)
        except RuntimeError:  # loop закрыт
            pass

    def _sync_driver(self) -> None:
        """Включить или выключить драйвер пейсера по текущему состоянию (поток loop)."""
        with self._lock:
            loop = self._loop
            if loop is None:
                return
            want = self._playback is not None and not self._paused and (bool(self._taps) or self.no_subscriber == 'play')
        pacer = get_pacer(loop)
        if want and not self._driving:
            self._driving = True
            pacer.add_driver(self)
        elif not want and self._driving:
            self._driving = False
            pacer.remove_driver(self)

    # управление

    def play(
        self,
        source: AudioSource,
        after: Optional[Callable[[Optional[Exception]], Any]],
        encoder_options: Optional[Dict[str, Any]] = None,
    ) -> None:
        slot = _EncoderSlot(EncoderOptions.from_dict(encoder_options))
        with self._lock:
            old = self._playback
            if old is not None and not self._paused:
                raise ClientException('Already playing audio.')
            self._playback = _Playback(source, after, wait_for=old, encoder=slot)
            self._paused = False
            self._played_samples = 0
            self._realign = True
            self._status = 'buffering'
            if old is not None:
                old.stop(cleanup=True)
            self._autopause_if_unheard()
            self._wake_taps()
        self._request_sync()
        if old is not None:
            dispatch_after(old, None)

    def replace_source(self, source: AudioSource) -> None:
        """Подменить источник «на лету» (как ``SourceAudioTrack.replace_source``): без cleanup прежнего."""
        with self._lock:
            old = self._playback
            if old is None:
                raise ValueError('the broadcast is not playing anything')
            self._playback = _Playback(source, old.after, wait_for=old, frames=old.queue, encoder=old.encoder)
            old.stop(cleanup=False)

    def stop(self) -> None:
        with self._lock:
            pb = self._playback
        if pb is not None:
            self._end(pb, None)

    def pause(self) -> None:
        with self._lock:
            self._paused = True
            if self._playback is not None:
                self._set_status('paused')
        self._request_sync()

    def resume(self) -> None:
        with self._lock:
            self._paused = False
            pb = self._playback
            if pb is not None:
                self._realign = True
                self._set_status('playing' if pb.delivered else 'buffering')
                self._autopause_if_unheard()
        self._request_sync()

    # подписки

    def attach(
        self,
        track: Any,
        owner: Any,
        after: Optional[Callable[[Optional[Exception]], Any]],
    ) -> BroadcastTap:
        with self._lock:
            tap = BroadcastTap(self, track, owner, after)
            self._taps.append(tap)
        self._request_sync()
        return tap

    def detach(self, tap: BroadcastTap) -> None:
        with self._lock:
            try:
                self._taps.remove(tap)
            except ValueError:
                return
            self._autopause_if_unheard()
        self._request_sync()

    # часы

    def _end(self, pb: _Playback, error: Optional[Exception]) -> None:
        with self._lock:
            if self._playback is not pb:
                return
            self._playback = None
            self._paused = False
            pb.stop(cleanup=True)
            self._set_status('idle')
            self._wake_taps()
        self._request_sync()
        dispatch_after(pb, error)

    def on_tick(self, tick: int) -> None:
        """Тик пейсера (поток loop): часы станции и публикация не больше 3 кадров в кольцо."""
        with self._lock:
            pb = self._playback
            if pb is None or self._paused:
                self._request_sync()
                return
            if self.no_subscriber == 'pause' and not any(tap.active for tap in self._taps):
                if self._status != 'autopaused':
                    self._set_status('autopaused')
                self._realign = True
                return
            if self._status == 'autopaused':
                self._set_status('playing' if pb.delivered else 'buffering')
            if self._status == 'buffering' and len(pb.queue) < START_FRAMES and not pb.exited.is_set():
                return
            due = tick * SAMPLES_PER_FRAME
            if self._realign:
                self._realign = False
                self._sent = max(self._sent, due)
            if due - self._sent > RESYNC_FRAMES * SAMPLES_PER_FRAME:
                self._sent = due - SAMPLES_PER_FRAME
                self.resyncs += 1
            budget = 0
            while self._sent < due and budget < MAX_BURST * SAMPLES_PER_FRAME:
                item = pb.queue.get_nowait()
                if item is None:
                    # очередь пуста (читатель не успел): дыра во времени
                    if pb.delivered:
                        self.underruns += 1
                    self._sent = max(self._sent, due)
                    break
                if isinstance(item, _End):
                    if item.owner is pb:
                        self._end(pb, item.error)
                        break
                    continue
                pb.delivered += 1
                item.timestamp = self._sent
                self._ring.publish(item)
                self.frames_published += 1
                self._played_samples += item.samples
                self._sent += item.samples
                budget += item.samples
                self._set_status('playing')
