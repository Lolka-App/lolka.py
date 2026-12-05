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

# Внутренний модуль: медиа-примитивы WebRTC voice-слоя (Opus-кадры, кодирование PCM,
# пейсер 20 мс, очередь кадров, перехват кодирования в aiortc).
# Не зависит от libopus в системе: PCM кодирует libopus из колёс PyAV.
# Импорты абсолютные, чтобы файл без изменений работал и в pylolka.

from __future__ import annotations

import asyncio
import logging
import math
import threading
import weakref
from array import array
from collections import deque
from fractions import Fraction
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple

import av

try:
    import audioop  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - зависит от версии Python
    audioop = None

_log = logging.getLogger('lolka.voice')

SAMPLE_RATE = 48000
CHANNELS = 2
# 20 мс аудио: 48 кГц, stereo, s16le.
SAMPLES_PER_FRAME = 960
FRAME_BYTES = SAMPLES_PER_FRAME * CHANNELS * 2
FRAME_DURATION = 0.02

# Уровни (dBov) для Opus-кадров без декодирования, см. opus_level().
LEVEL_SILENCE = -127
LEVEL_VOICE = -30
# Тихий кадр хвоста: цифровая тишина libopus.
SILENT_PACKET = b'\xf8\xff\xfe'
# Сколько тихих кадров подряд уходит в эфир перед тем, как бот замолкает.
SILENT_FRAMES_SENT = 5
# Пейсер: не больше стольких пакетов за одно пробуждение, при отставании больше
# стольких кадров – пропуск во времени.
MAX_BURST = 3
RESYNC_FRAMES = 10
LATE_TICK_SECONDS = 0.005
# Трансляция: кольцо готовых кадров станции, на сколько кадров подписка может отстать,
# сколько кадров нужно в очереди источника перед первой публикацией.
RING_FRAMES = 104
TAP_MAX_LAG = RESYNC_FRAMES
START_FRAMES = 5


class OpusFrame:
    """Один готовый к отправке Opus-пакет."""

    __slots__ = ('payload', 'samples', 'level_dbov', 'silent', 'timestamp')

    def __init__(self, payload: bytes, samples: int, level_dbov: int, silent: bool, timestamp: int = 0) -> None:
        self.payload = payload
        self.samples = samples
        self.level_dbov = level_dbov
        self.silent = silent
        self.timestamp = timestamp

    def __repr__(self) -> str:
        return f'<OpusFrame bytes={len(self.payload)} samples={self.samples} level={self.level_dbov} silent={self.silent}>'


# Opus: разбор TOC (RFC 6716, §3.1-3.2)

# Длительность одного кадра в сэмплах 48 кГц по полю config (TOC >> 3).
_FRAME_SAMPLES = (
    [480, 960, 1920, 2880] * 3  # SILK NB / MB / WB: 10, 20, 40, 60 мс
    + [480, 960] * 2  # Hybrid SWB / FB: 10, 20 мс
    + [120, 240, 480, 960] * 4  # CELT NB / WB / SWB / FB: 2.5, 5, 10, 20 мс
)
_MAX_PACKET_SAMPLES = 5760  # 120 мс


def _read_length(data: bytes, pos: int) -> Tuple[int, int]:
    if pos >= len(data):
        raise ValueError('truncated frame length')
    first = data[pos]
    if first < 252:
        return first, pos + 1
    if pos + 1 >= len(data):
        raise ValueError('truncated frame length')
    return 4 * data[pos + 1] + first, pos + 2


def _opus_frames(data: bytes) -> List[bytes]:
    """Кадры (без TOC) пакета; ``ValueError`` – пакет не разобрать."""
    if not data:
        raise ValueError('empty packet')
    code = data[0] & 3
    body = data[1:]
    if code == 0:
        return [bytes(body)]
    if code == 1:
        if len(body) % 2:
            raise ValueError('odd length of a code 1 packet')
        half = len(body) // 2
        return [bytes(body[:half]), bytes(body[half:])]
    if code == 2:
        length, pos = _read_length(data, 1)
        if pos + length > len(data):
            raise ValueError('frame is longer than the packet')
        return [bytes(data[pos : pos + length]), bytes(data[pos + length :])]
    if len(data) < 2:
        raise ValueError('truncated code 3 packet')
    flags = data[1]
    vbr = bool(flags & 0x80)
    padded = bool(flags & 0x40)
    count = flags & 0x3F
    if count == 0:
        raise ValueError('code 3 packet without frames')
    pos = 2
    padding = 0
    if padded:
        while True:
            if pos >= len(data):
                raise ValueError('truncated padding length')
            byte = data[pos]
            pos += 1
            if byte == 255:
                padding += 254
            else:
                padding += byte
                break
    end = len(data) - padding
    if end < pos:
        raise ValueError('padding is longer than the packet')
    lengths: List[int] = []
    if vbr:
        for _ in range(count - 1):
            length, pos = _read_length(data, pos)
            lengths.append(length)
        last = end - pos - sum(lengths)
        if last < 0:
            raise ValueError('frames are longer than the packet')
        lengths.append(last)
    else:
        total = end - pos
        if total % count:
            raise ValueError('uneven CBR frames')
        lengths = [total // count] * count
    frames = []
    for length in lengths:
        frames.append(bytes(data[pos : pos + length]))
        pos += length
    return frames


def opus_packet_info(data: bytes) -> Tuple[int, int]:
    """``(frame_samples, frame_count)`` Opus-пакета.

    ``frame_samples`` – длительность одного кадра в сэмплах 48 кГц. Если пакет
    разобрать нельзя, он считается одним кадром 20 мс.
    """
    if not data:
        return SAMPLES_PER_FRAME, 1
    samples = _FRAME_SAMPLES[data[0] >> 3]
    code = data[0] & 3
    if code == 0:
        count = 1
    elif code in (1, 2):
        count = 2
    else:
        if len(data) < 2:
            return SAMPLES_PER_FRAME, 1
        count = data[1] & 0x3F
        if count == 0:
            return SAMPLES_PER_FRAME, 1
    if samples * count > _MAX_PACKET_SAMPLES:
        return SAMPLES_PER_FRAME, 1
    return samples, count


def split_opus_packet(data: bytes) -> List[bytes]:
    """Разрезать пакет из нескольких 20-мс кадров на одиночные пакеты (без перекодирования).

    Всё остальное (один кадр, кадры не по 20 мс, неразобранный пакет) возвращается как есть.
    """
    samples, count = opus_packet_info(data)
    if count < 2 or samples != SAMPLES_PER_FRAME:
        return [data]
    try:
        frames = _opus_frames(data)
    except ValueError:
        return [data]
    if len(frames) != count:
        return [data]
    toc = data[0] & 0xFC  # config и stereo-бит, code 0
    return [bytes([toc]) + frame for frame in frames]


def is_silent_opus(data: bytes) -> bool:
    """DTX-кадры (1-2 байта) и цифровая тишина libopus (``F8 FF FE``)."""
    return len(data) <= 3


def opus_level(silent: bool) -> int:
    return LEVEL_SILENCE if silent else LEVEL_VOICE


def is_opus_header(data: bytes) -> bool:
    return data.startswith(b'OpusHead') or data.startswith(b'OpusTags')


def passthrough_frames(packet: bytes) -> List[OpusFrame]:
    """Пакет Opus-источника -> кадры к отправке как есть. Заголовки OpusHead/OpusTags пропускаются."""
    if is_opus_header(packet):
        return []
    frames = []
    for part in split_opus_packet(packet):
        samples, count = opus_packet_info(part)
        silent = is_silent_opus(part)
        frames.append(OpusFrame(part, samples * count, opus_level(silent), silent))
    return frames


# PCM -> Opus


def pcm_level_dbov(pcm: bytes) -> int:
    """Уровень PCM s16le в dBov по RFC 6465: от -127 (тишина) до 0 (полная шкала)."""
    if not pcm:
        return LEVEL_SILENCE
    if audioop is not None:
        rms = float(audioop.rms(pcm, 2))
    else:
        samples = array('h')
        samples.frombytes(pcm[: len(pcm) - len(pcm) % 2])
        sparse = samples[::8]
        if not sparse:
            return LEVEL_SILENCE
        rms = math.sqrt(sum(s * s for s in sparse) / len(sparse))
    if rms <= 0:
        return LEVEL_SILENCE
    db = 20 * math.log10(rms / 32767)
    return int(round(min(0.0, max(float(LEVEL_SILENCE), db))))


_BANDWIDTH_CUTOFF = {
    'narrow': 4000,
    'medium': 6000,
    'wide': 8000,
    'superwide': 12000,
    'full': 20000,
}


class EncoderOptions:
    """Параметры кодирования PCM из ``VoiceClient.play()``."""

    __slots__ = ('application', 'bitrate', 'fec', 'packet_loss', 'cutoff')

    def __init__(
        self,
        application: str = 'audio',
        bitrate: int = 128,
        fec: bool = True,
        expected_packet_loss: float = 0.15,
        bandwidth: str = 'full',
        signal_type: str = 'auto',
    ) -> None:
        # signal_type: у ffmpeg-libopus нет такой опции, параметр игнорируется
        self.application = application if application in ('voip', 'audio', 'lowdelay') else 'audio'
        self.bitrate = max(16, min(512, int(bitrate))) * 1000
        self.fec = bool(fec)
        self.packet_loss = max(0, min(100, int(float(expected_packet_loss) * 100)))
        self.cutoff = _BANDWIDTH_CUTOFF.get(bandwidth, 20000)

    @classmethod
    def from_dict(cls, options: Optional[Dict[str, Any]]) -> 'EncoderOptions':
        return cls(**(options or {}))

    def codec_options(self) -> Dict[str, str]:
        return {
            'application': self.application,
            'frame_duration': '20',
            'packet_loss': str(self.packet_loss),
            'fec': '1' if self.fec else '0',
            'vbr': 'on',
            'cutoff': str(self.cutoff),
        }


class PcmOpusEncoder:
    """Кодирует PCM s16le stereo 48 кГц кадрами по 20 мс в Opus (libopus из PyAV).

    У энкодера есть задержка: пакеты выходят с отставанием, остаток отдаёт :meth:`flush`.
    Уровни входных кадров сопоставляются выходным пакетам по порядку.
    """

    def __init__(self, options: Optional[EncoderOptions] = None) -> None:
        self.options = options or EncoderOptions()
        ctx = av.CodecContext.create('libopus', 'w')
        ctx.sample_rate = SAMPLE_RATE
        ctx.layout = 'stereo'
        ctx.format = 's16'
        ctx.bit_rate = self.options.bitrate
        # опции, которых нет в сборке libopus, ffmpeg молча пропускает
        ctx.options = self.options.codec_options()
        ctx.open()
        unused = dict(ctx.options or {})
        if unused:
            _log.debug('voice: libopus of this build did not take the options %s', unused)
        self._ctx = ctx
        self._pts = 0
        self._levels: Deque[int] = deque()
        # хвост задержки энкодера (flush) несёт звук последних кадров
        self._last_level = LEVEL_SILENCE

    def _wrap(self, packets: Any) -> List[OpusFrame]:
        out = []
        for packet in packets:
            data = bytes(packet)
            if self._levels:
                self._last_level = self._levels.popleft()
            level = self._last_level
            # С FEC и потерями libopus кодирует цифровую тишину не 3-байтовым пакетом, а обычным
            # (~95 байт, режим Hybrid), поэтому тишину определяем по самому PCM, а не по размеру.
            silent = level <= LEVEL_SILENCE or is_silent_opus(data)
            out.append(OpusFrame(data, SAMPLES_PER_FRAME, LEVEL_SILENCE if silent else level, silent))
        return out

    def encode(self, pcm: bytes, level_dbov: Optional[int] = None) -> List[OpusFrame]:
        """Закодировать ровно 20 мс PCM (``FRAME_BYTES`` байт)."""
        if len(pcm) != FRAME_BYTES:
            raise ValueError(f'expected {FRAME_BYTES} bytes of PCM, got {len(pcm)}')
        frame = av.AudioFrame(format='s16', layout='stereo', samples=SAMPLES_PER_FRAME)
        frame.sample_rate = SAMPLE_RATE
        frame.pts = self._pts
        frame.time_base = Fraction(1, SAMPLE_RATE)
        frame.planes[0].update(pcm)
        self._pts += SAMPLES_PER_FRAME
        self._levels.append(pcm_level_dbov(pcm) if level_dbov is None else level_dbov)
        return self._wrap(self._ctx.encode(frame))

    def flush(self) -> List[OpusFrame]:
        """Достать пакеты, застрявшие в задержке энкодера (конец источника)."""
        frames = self._wrap(self._ctx.encode(None))
        self._levels.clear()
        return frames


# Очередь кадров между потоком-читателем и треком


class FrameQueue:
    """Ограниченная очередь на Condition + deque: писатель ждёт без опроса по таймауту."""

    def __init__(self, maxsize: int) -> None:
        self._maxsize = maxsize
        self._items: Deque[Any] = deque()
        self._cond = threading.Condition()
        self._closed = False

    def put(self, item: Any, should_stop: Optional[Callable[[], bool]] = None) -> bool:
        """Положить элемент, ожидая место. ``False`` – очередь закрыта или писателя остановили.

        Остановленный писатель просыпается по :meth:`wake`.
        """
        with self._cond:
            while len(self._items) >= self._maxsize:
                if self._closed or (should_stop is not None and should_stop()):
                    return False
                self._cond.wait()
            if self._closed or (should_stop is not None and should_stop()):
                return False
            self._items.append(item)
            return True

    def get_nowait(self) -> Any:
        """Забрать элемент и разбудить писателя; ``None``, если очередь пуста."""
        with self._cond:
            if not self._items:
                return None
            item = self._items.popleft()
            self._cond.notify_all()
            return item

    def wake(self) -> None:
        with self._cond:
            self._cond.notify_all()

    def close(self) -> None:
        with self._cond:
            self._closed = True
            self._cond.notify_all()

    def __len__(self) -> int:
        with self._cond:
            return len(self._items)


# Кольцо кадров трансляции


class FrameRing:
    """Кольцо последних опубликованных кадров станции: кадры неизменяемы и общие для всех подписок."""

    __slots__ = ('head', '_slots', '_size')

    def __init__(self, size: int = RING_FRAMES) -> None:
        self._size = size
        self._slots: List[Optional[OpusFrame]] = [None] * size
        #: монотонный индекс следующей публикации
        self.head = 0

    def publish(self, frame: OpusFrame) -> None:
        self._slots[self.head % self._size] = frame
        self.head += 1

    def get(self, index: int) -> Optional[OpusFrame]:
        """Кадр по индексу; ``None``, если он ещё не опубликован или уже перезаписан."""
        if index < 0 or index >= self.head or index < self.head - self._size:
            return None
        return self._slots[index % self._size]


class RingTap:
    """Курсор подписки в :class:`FrameRing`. Отставшая больше :data:`TAP_MAX_LAG` подписка прыгает к новейшему кадру."""

    __slots__ = ('ring', 'cursor', 'skipped')

    def __init__(self, ring: FrameRing) -> None:
        self.ring = ring
        self.cursor = ring.head
        #: сколько кадров пропущено прыжками
        self.skipped = 0

    @property
    def pending(self) -> bool:
        return self.ring.head > self.cursor

    def seek_head(self) -> None:
        """Начать с первого кадра, который будет опубликован после этого вызова."""
        self.cursor = self.ring.head

    def take(self) -> Optional[OpusFrame]:
        ring = self.ring
        head = ring.head
        if head <= self.cursor:
            return None
        newest = ring.get(head - 1)
        frame = ring.get(self.cursor)
        # отставание меряется во времени (по позициям кадров станции), а не в кадрах:
        # кадры бывают по 2.5 и 5 мс
        if frame is None or newest.timestamp - frame.timestamp >= TAP_MAX_LAG * SAMPLES_PER_FRAME:
            self.skipped += head - 1 - self.cursor
            self.cursor = head - 1
            frame = newest
        self.cursor += 1
        return frame


# Пейсер: один тик 20 мс на event loop


class Pacer:
    """Общий таймер 20 мс на event loop с абсолютным расписанием ``t0 + n * 20 мс``.

    Не копит дрейф и работает, только пока есть ждущие тика или драйверы. Драйвер
    (``on_tick(tick)``) вызывается на каждом тике раньше, чем выполняются ждущие futures.
    """

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.t0 = loop.time()
        self._waiters: List[asyncio.Future] = []
        self._drivers: List[Any] = []
        self._handle: Optional[asyncio.TimerHandle] = None
        self._next = 0
        #: номер последнего сработавшего тика (расписание, а не момент пробуждения)
        self.fired = 0

    def tick(self) -> int:
        """Номер текущего тика (с допуском 20 мкс на раннее срабатывание таймера)."""
        return int((self.loop.time() - self.t0) / FRAME_DURATION + 1e-3)

    @property
    def idle(self) -> bool:
        return self._handle is None and not self._waiters and not self._drivers

    def _schedule(self) -> None:
        self._handle = self.loop.call_at(self.t0 + self._next * FRAME_DURATION, self._fire)

    def wait(self) -> 'asyncio.Future[float]':
        """Future, который выполнится на ближайшем тике; результат – опоздание тика в секундах."""
        fut: asyncio.Future = self.loop.create_future()
        self._waiters.append(fut)
        if self._handle is None:
            self._next = self.tick() + 1
            self._schedule()
        return fut

    def add_driver(self, driver: Any) -> None:
        """Подключить драйвер (только из потока loop): его ``on_tick(tick)`` зовётся на каждом тике."""
        if driver in self._drivers:
            return
        self._drivers.append(driver)
        if self._handle is None:
            self._next = self.tick() + 1
            self._schedule()

    def remove_driver(self, driver: Any) -> None:
        """Отключить драйвер (только из потока loop)."""
        try:
            self._drivers.remove(driver)
        except ValueError:
            return
        if not self._drivers and not self._waiters and self._handle is not None:
            self._handle.cancel()
            self._handle = None

    def _fire(self) -> None:
        self._handle = None
        self.fired = self._next
        late = max(0.0, self.loop.time() - (self.t0 + self._next * FRAME_DURATION))
        for driver in list(self._drivers):
            try:
                driver.on_tick(self.fired)
            except Exception:
                _log.exception('voice: pacer driver failed')
        waiters, self._waiters = self._waiters, []
        for fut in waiters:
            if not fut.done():
                fut.set_result(late)
        if self._drivers and self._handle is None:
            self._next = max(self.fired + 1, self.tick() + 1)
            self._schedule()


_pacers: 'weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, Pacer]' = weakref.WeakKeyDictionary()


def get_pacer(loop: Optional[asyncio.AbstractEventLoop] = None) -> Pacer:
    loop = loop or asyncio.get_running_loop()
    pacer = _pacers.get(loop)
    if pacer is None:
        pacer = _pacers[loop] = Pacer(loop)
    return pacer


# Перехват кодирования в aiortc: готовый Opus в RTP без перекодирования


def sender_hook_supported(sender: Any) -> bool:
    if not hasattr(sender, '_next_encoded_frame'):
        return False
    try:
        from aiortc.rtcrtpsender import RTCEncodedFrame  # noqa: F401
    except ImportError:
        return False
    return True


def install_sender_hook(sender: Any, track: Any) -> bool:
    """Заставить ``RTCRtpSender`` брать готовые Opus-пакеты у ``track.next_frame()``.

    Перехватывается приватный ``_next_encoded_frame`` самого sender (атрибут
    экземпляра, глобального monkeypatch нет). ``False`` – перехват не поддерживается:
    трек отдаёт ``av.Packet`` через ``recv()`` (без audio level).
    """
    if sender is None or not sender_hook_supported(sender):
        return False
    if getattr(sender, '_lolka_hooked', False):
        return True
    from aiortc.rtcrtpsender import RTCEncodedFrame

    async def hook(*args: Any, **kwargs: Any) -> Any:
        frame = await track.next_frame()
        if not getattr(sender, '_enabled', True):
            return None
        return RTCEncodedFrame([frame.payload], frame.timestamp & 0xFFFFFFFF, frame.level_dbov)

    sender._next_encoded_frame = hook
    sender._lolka_hooked = True
    return True
