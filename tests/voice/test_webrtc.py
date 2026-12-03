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

from __future__ import annotations

import asyncio
import io
import subprocess
import sys
import threading
import wave
from fractions import Fraction

import av
import pytest
from aiortc import MediaStreamTrack
from aiortc.mediastreams import MediaStreamError

import lolka.voice_client as voice_client_module
from lolka.player import AudioSource, PCMAudio, PCMVolumeTransformer
from lolka import _voice_impl, _voice_media

FRAME_BYTES = _voice_impl.FRAME_BYTES


def test_imports_without_nacl_and_davey():
    code = (
        "import sys\n"
        "sys.modules['nacl'] = None\n"
        "sys.modules['davey'] = None\n"
        "import lolka\n"
        "assert 'nacl' not in [k for k, v in sys.modules.items() if v is not None]\n"
        "assert 'aiortc' not in sys.modules\n"
        "print(lolka.__version__)\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr


async def _pump_until(track, predicate, timeout=3.0):
    """Takes frames from the track (like the aiortc sender) until ``predicate()``."""
    frames = []

    async def run():
        while True:
            frames.append(await track.next_frame())

    task = asyncio.ensure_future(run())
    try:
        deadline = asyncio.get_running_loop().time() + timeout
        while not predicate():
            assert asyncio.get_running_loop().time() < deadline, "timed out"
            await asyncio.sleep(0.01)
    finally:
        task.cancel()
    return frames


async def _first_frame(track, timeout=3.0):
    return await asyncio.wait_for(track.next_frame(), timeout)


def _tone_pcm(frames=1, amplitude=8000, left_only=False):
    """20 ms stereo s16le chunks of a 440 Hz tone."""
    import math
    import struct

    out = bytearray()
    for n in range(frames * 960):
        v = int(amplitude * math.sin(2 * math.pi * 440 * n / 48000))
        out += struct.pack("<hh", v, 0 if left_only else v)
    return bytes(out)


@pytest.mark.asyncio
async def test_source_track_frames_pause_and_after():
    track = _voice_impl.SourceAudioTrack()
    results = []
    track.set_source(PCMAudio(io.BytesIO(_tone_pcm(40))), results.append)
    assert track.is_playing

    frame = await _first_frame(track)
    assert isinstance(frame, _voice_impl.OpusFrame)
    assert frame.samples == 960
    assert not frame.silent
    assert track.is_playing

    track.pause()
    assert track.is_paused
    played = track.played_frames
    sent = track.packets_sent
    # paused: the track gives nothing, no matter how long we wait
    await asyncio.sleep(0.2)
    while True:  # the tail of 100 ms of silent frames, then nothing
        try:
            await asyncio.wait_for(track.next_frame(), 0.3)
        except asyncio.TimeoutError:
            break
    sent = track.packets_sent
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(track.next_frame(), 0.2)
    assert track.packets_sent == sent
    assert track.played_frames == played

    track.resume()
    await _pump_until(track, lambda: results == [None])
    assert track.source is None
    assert track.played_frames > played
    assert track.packets_sent > sent


@pytest.mark.asyncio
async def test_stop_source_calls_after_once():
    track = _voice_impl.SourceAudioTrack()
    results = []
    track.set_source(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES * 5)), results.append)
    track.stop_source()
    track.stop_source()
    await asyncio.sleep(0.2)
    assert results == [None]


class _FakeConn:
    def __init__(self):
        self.out_track = _voice_impl.SourceAudioTrack()
        self.closed = False

    async def close(self):
        self.closed = True


class _FakeClient:
    def __init__(self, loop):
        self._connection = type("S", (), {"loop": loop, "user": None})()
        self.loop = loop


def _make_vc():
    loop = asyncio.get_running_loop()
    vc = voice_client_module.VoiceClient(_FakeClient(loop), channel=object())
    vc._conn = _FakeConn()
    vc._connected = True
    vc._state_ready.set()
    return vc


@pytest.mark.asyncio
async def test_stop_calls_after():
    vc = _make_vc()
    seen = []
    vc.play(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES * 10)), after=seen.append)
    vc.stop()
    await asyncio.sleep(0.2)
    assert seen == [None]


@pytest.mark.asyncio
async def test_play_after_with_wait_finish_is_not_supported():
    vc = _make_vc()
    with pytest.raises(TypeError):
        vc.play(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES)), wait_finish=True)


@pytest.mark.asyncio
async def test_play_twice_raises():
    vc = _make_vc()
    vc.play(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES)))
    with pytest.raises(voice_client_module.ClientException):
        vc.play(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES)))


class _Tracked(AudioSource):
    def __init__(self, frames=1000):
        self.frames = frames
        self.cleaned = threading.Event()

    def read(self):
        if self.cleaned.is_set() or self.frames <= 0:
            return b""
        self.frames -= 1
        return b"\x01\x00" * (FRAME_BYTES // 2)

    def cleanup(self):
        self.cleaned.set()


@pytest.mark.asyncio
async def test_source_setter_wraps_without_cleaning_up_the_old_source():
    vc = _make_vc()
    orig = _Tracked()
    vc.play(orig)
    track = vc._conn.out_track
    await _first_frame(track)
    vc.source = PCMVolumeTransformer(orig)
    assert isinstance(vc.source, PCMVolumeTransformer)
    await asyncio.sleep(0.2)
    assert not orig.cleaned.is_set()
    assert vc.is_playing()
    before = track.played_frames
    await _pump_until(track, lambda: track.played_frames > before + 2)
    vc.stop()
    await asyncio.sleep(0.2)
    assert orig.cleaned.is_set()


@pytest.mark.asyncio
async def test_stop_while_paused_cleans_up_the_source():
    vc = _make_vc()
    first = _Tracked()
    vc.play(first)
    vc.pause()
    vc.stop()
    assert not vc.is_playing()
    await asyncio.sleep(0.2)
    assert first.cleaned.is_set()


@pytest.mark.asyncio
async def test_after_runs_outside_the_event_loop_thread():
    vc = _make_vc()
    loop_thread = threading.get_ident()
    seen = {}
    done = threading.Event()

    def after(exc):
        seen["thread"] = threading.get_ident()
        done.set()

    vc.play(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES)), after=after)
    await _pump_until(vc._conn.out_track, done.is_set)
    assert seen["thread"] != loop_thread


@pytest.mark.asyncio
async def test_after_may_start_the_next_source_from_its_thread():
    vc = _make_vc()
    second_done = threading.Event()
    second = PCMAudio(io.BytesIO(b"\x01\x00" * (FRAME_BYTES // 2) * 2))

    def after_first(exc):
        vc.play(second, after=lambda e: second_done.set())

    vc.play(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES)), after=after_first)
    await _pump_until(vc._conn.out_track, second_done.is_set)


@pytest.mark.asyncio
async def test_after_blocking_on_the_loop_does_not_deadlock():
    # the FAQ recipe: run a coroutine on the bot loop and wait for it in ``after``
    vc = _make_vc()
    done = threading.Event()
    ran = []

    async def coro():
        ran.append(1)

    def after(exc):
        asyncio.run_coroutine_threadsafe(coro(), vc.loop).result(timeout=5)
        done.set()

    vc.play(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES)), after=after)
    await _pump_until(vc._conn.out_track, done.is_set)
    assert ran == [1]


class _FakeRemoteTrack(MediaStreamTrack):
    kind = "audio"

    def __init__(self, frames):
        super().__init__()
        self._frames = list(frames)

    async def recv(self):
        if not self._frames:
            raise MediaStreamError
        await asyncio.sleep(0)
        return self._frames.pop(0)


def _frame(value: int, samples: int = 960):
    frame = av.AudioFrame(format="s16", layout="stereo", samples=samples)
    frame.sample_rate = 48000
    frame.pts = 0
    frame.time_base = Fraction(1, 48000)
    frame.planes[0].update(bytes([value]) * frame.planes[0].buffer_size)
    return frame


class _QueueTrack(MediaStreamTrack):
    """Remote track fed by the test; ``None`` ends it."""

    kind = "audio"

    def __init__(self):
        super().__init__()
        self.queue = asyncio.Queue()

    async def recv(self):
        item = await self.queue.get()
        if item is None:
            raise MediaStreamError
        return item


@pytest.mark.asyncio
async def test_unread_remote_track_is_drained():
    vc = _make_vc()
    remote = _QueueTrack()
    vc._handle_track(remote, 5, "p")
    for _ in range(20):
        remote.queue.put_nowait(_frame(1))
    await asyncio.sleep(0.2)
    assert remote.queue.empty()


@pytest.mark.asyncio
async def test_voice_server_update_waits_for_endpoint():
    vc = _make_vc()
    vc._connected = False
    await vc.on_voice_server_update({"token": "t", "endpoint": None, "guild_id": "1"})
    assert not vc._server_ready.is_set()
    await vc.on_voice_server_update(
        {"token": "t", "endpoint": "voice.example:443", "guild_id": "1"}
    )
    assert vc._server_ready.is_set()
    assert vc.endpoint == "voice.example:443"
    assert vc.token == "t"


@pytest.mark.asyncio
async def test_voice_state_update_without_channel_tears_down():
    vc = _make_vc()
    conn = vc._conn
    vc.cleanup = lambda: None
    await vc.on_voice_state_update({"session_id": "s", "channel_id": None})
    await asyncio.sleep(0.05)
    assert vc.session_id == "s"
    assert not vc.is_connected()
    assert conn.closed


class _OpusSource(AudioSource):
    def __init__(self, packets):
        self.packets = list(packets)
        self.cleaned = False

    def read(self):
        return self.packets.pop(0) if self.packets else b""

    def is_opus(self):
        return True

    def cleanup(self):
        self.cleaned = True


def _opus_packets(frames=10):
    encoder = _voice_media.PcmOpusEncoder()
    pcm = _tone_pcm(frames)
    out = []
    for i in range(frames):
        out += [f.payload for f in encoder.encode(pcm[i * FRAME_BYTES : (i + 1) * FRAME_BYTES])]
    return out


def _code3_vbr(frames, config_toc):
    """Packet of several frames (code 3, VBR) from single-frame payloads."""
    out = bytearray([config_toc | 3, 0x80 | len(frames)])
    for frame in frames[:-1]:
        assert len(frame) < 252
        out.append(len(frame))
    for frame in frames:
        out += frame
    return bytes(out)


@pytest.mark.asyncio
async def test_opus_source_is_passed_through_without_decoding_and_60ms_packets_are_split(monkeypatch):
    from lolka import opus

    def boom(*args, **kwargs):
        raise opus.OpusNotLoaded()

    # libopus of the system must not be needed: neither decoder nor encoder of lolka.opus
    monkeypatch.setattr(opus, "Decoder", boom)
    monkeypatch.setattr(opus, "Encoder", boom)
    bodies = [bytes([i + 1]) * 40 for i in range(3)]
    small = [bytes([0x7C]) + body for body in bodies]  # CELT FB 20 ms, stereo, code 0
    packet60 = _code3_vbr(bodies, 0x7C)
    assert _voice_media.opus_packet_info(packet60) == (960, 3)
    track = _voice_impl.SourceAudioTrack()
    done = []
    source = _OpusSource([b"OpusHead" + bytes(11), b"OpusTags" + bytes(8)] + [packet60] * 4)
    track.set_source(source, done.append)
    frames = await _pump_until(track, lambda: done)
    # (after the end of the source goes the tail of silent frames)
    assert [f.payload for f in frames if not f.silent] == small * 4
    assert track.played_frames == 12
    assert source.cleaned


@pytest.mark.asyncio
async def test_play_of_an_opus_source_does_not_need_libopus(monkeypatch):
    from lolka import opus

    def boom(*args, **kwargs):
        raise opus.OpusNotLoaded()

    monkeypatch.setattr(opus, "Decoder", boom)
    vc = _make_vc()
    done = []
    vc.play(_OpusSource(_opus_packets(5)), after=done.append)
    await _pump_until(vc._conn.out_track, lambda: done)
    assert vc._conn.out_track.packets_sent >= 5


@pytest.mark.asyncio
async def test_read_exception_calls_after_with_it_and_cleans_up():
    class Broken(AudioSource):
        cleaned = False

        def read(self):
            raise ValueError("boom")

        def cleanup(self):
            Broken.cleaned = True

    vc = _make_vc()
    errors = []
    vc.play(Broken(), after=errors.append)
    await _pump_until(vc._conn.out_track, lambda: errors)
    assert isinstance(errors[0], ValueError)
    assert Broken.cleaned
    assert not vc.is_playing()


@pytest.mark.asyncio
async def test_replace_source_keeps_the_read_ahead_frames():
    class Counter(AudioSource):
        def __init__(self):
            self.n = 0

        def read(self):
            self.n += 1
            return _tone_pcm(1)

    class Wrapper(AudioSource):
        def __init__(self, inner):
            self.inner = inner

        def read(self):
            return self.inner.read()

    track = _voice_impl.SourceAudioTrack()
    inner = Counter()
    track.set_source(inner)
    await asyncio.sleep(0.5)  # the reader fills its read-ahead queue
    old_queue = track._playback.queue
    assert len(old_queue) >= _voice_impl.READ_AHEAD_FRAMES - 2
    for _ in range(3):
        await _first_frame(track)
    track.replace_source(Wrapper(track.source))
    # the frames read ahead (already Opus) are handed to the new reader, not lost
    assert track._playback.queue is old_queue
    assert len(old_queue) >= _voice_impl.READ_AHEAD_FRAMES - 6
    before = track.played_frames
    await _pump_until(track, lambda: track.played_frames >= before + 10)
    assert track.is_playing
    track.stop_source()


@pytest.mark.asyncio
async def test_stop_while_waiting_for_the_previous_reader_cleans_up_after_it_exits():
    release = threading.Event()
    events = []

    class Blocking(AudioSource):
        def read(self):
            release.wait(5)
            return b"\x00" * FRAME_BYTES

    class Inner(AudioSource):
        def read(self):
            return b""

        def cleanup(self):
            events.append("cleanup")

    track = _voice_impl.SourceAudioTrack()
    track.set_source(Blocking())
    await asyncio.sleep(0.1)
    track.replace_source(Inner())
    track.stop_source()
    await asyncio.sleep(0.3)
    assert events == []  # the old reader is still inside read()
    release.set()
    await asyncio.sleep(0.5)
    assert events[:1] == ["cleanup"]  # (AudioSource.__del__ may add another)

@pytest.mark.asyncio
async def test_replaced_reader_chain_never_reads_in_parallel_with_a_hung_read(monkeypatch):
    monkeypatch.setattr(_voice_impl, "AFTER_JOIN_TIMEOUT", 0.2)
    release = threading.Event()
    log = []

    class Hung(AudioSource):
        def read(self):
            log.append("hung-in")
            release.wait(5)
            log.append("hung-out")
            return b""

    class Wrapper(AudioSource):
        def __init__(self, inner):
            self.inner = inner

        def read(self):
            log.append("wrapper-read")
            return b""

    track = _voice_impl.SourceAudioTrack()
    track.set_source(Hung())
    await asyncio.sleep(0.1)
    track.replace_source(Wrapper(track.source))
    track.replace_source(Wrapper(track.source))
    await asyncio.sleep(0.6)  # longer than AFTER_JOIN_TIMEOUT
    assert log == ["hung-in"]
    release.set()
    await asyncio.sleep(0.3)
    assert log[:2] == ["hung-in", "hung-out"]
    track.stop_source()


@pytest.mark.asyncio
async def test_replace_source_after_the_old_one_ended_keeps_encoding_pcm():
    class Counter(AudioSource):
        def __init__(self, n):
            self.n, self.i = n, 0

        def read(self):
            if self.i >= self.n:
                return b""
            self.i += 1
            return _tone_pcm(1)

    afters = []
    track = _voice_impl.SourceAudioTrack()
    track.set_source(Counter(3), afters.append)
    await asyncio.sleep(0.3)  # the first reader has ended and flushed the shared encoder
    track.replace_source(Counter(5))
    await _pump_until(track, lambda: afters)
    assert afters == [None]
    assert 8 <= track.played_frames <= 10  # every frame of both sources (+ the encoder tails)
