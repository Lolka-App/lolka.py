from __future__ import annotations

import asyncio
import io
import math
import struct
import threading
import time
from types import SimpleNamespace

import pytest

import lolka
from lolka import _voice_impl
from lolka import _voice_media as vm
from lolka.errors import ClientException
from lolka.player import AudioSource, PCMAudio, PCMVolumeTransformer

from .test_client_lifecycle import make_vc, vserveru, vsu, wait_for

pytestmark = pytest.mark.asyncio

SILENT = b'\xf8\xff\xfe'


def packet(i):
    # CELT FB 20 ms stereo (TOC 0xFC), the index of the packet is in the payload
    return bytes([0xFC, i >> 8, i & 255]) + b'\x07' * 20


def packet_5ms(i):
    # CELT FB 5 ms stereo (TOC 0xEC): four packets per 20 ms
    return bytes([0xEC, i >> 8, i & 255]) + b'\x07' * 20


def index(frame):
    return frame.payload[1] * 256 + frame.payload[2]


def tone(frames):
    out = bytearray()
    for n in range(frames * 960):
        v = int(8000 * math.sin(2 * math.pi * 440 * n / 48000))
        out += struct.pack('<hh', v, v)
    return bytes(out)


class CountingSource(AudioSource):
    """Opus source with a counter of read() calls; ``start`` shifts the indexes of the packets."""

    def __init__(self, count, start=0, error_at=None, make=None):
        make = make or packet
        self.packets = [make(start + i) for i in range(count)]
        self.error_at = error_at
        self.reads = 0
        self.cleaned = 0

    def read(self):
        self.reads += 1
        if self.error_at is not None and self.reads > self.error_at:
            raise RuntimeError('boom')
        return self.packets.pop(0) if self.packets else b''

    def cleanup(self):
        self.cleaned += 1

    def is_opus(self):
        return True


class Room:
    """A room: its own track and a task that pulls frames from it like aiortc does."""

    def __init__(self, radio, after='record', pull=True):
        self.owner = SimpleNamespace(loop=asyncio.get_running_loop())
        self.track = _voice_impl.SourceAudioTrack()
        self.frames = []
        self.times = []
        self.left = []
        self.stall_until = 0.0
        self.task = asyncio.ensure_future(self._run()) if pull else None
        self.track.subscribe(radio._get_station(), self.owner, self.left.append if after == 'record' else after)

    async def _run(self):
        try:
            while True:
                # the stall ends on a tick, like a delayed coroutine of the sender would wake up
                while time.monotonic() < self.stall_until:
                    await vm.get_pacer().wait()
                frame = await self.track.next_frame()
                self.frames.append(frame)
                self.times.append(time.monotonic())
        except asyncio.CancelledError:
            pass

    def payloads(self):
        return [f.payload for f in self.frames]

    def real(self):
        return [f for f in self.frames if not f.silent]

    def start(self):
        self.task = asyncio.ensure_future(self._run())

    def close(self):
        if self.task is not None:
            self.task.cancel()
        self.track.stop_source()


class Rooms(list):
    """Rooms of a test and the broadcasts they listen to: everything is stopped after the test."""

    def __init__(self):
        super().__init__()
        self.radios = []


@pytest.fixture
def rooms():
    created = Rooms()
    yield created
    for room in created:
        room.close()
    for radio in created.radios:
        radio.stop()


def make_rooms(rooms, radio, count, pull=True):
    made = [Room(radio, pull=pull) for _ in range(count)]
    rooms.extend(made)
    if radio not in rooms.radios:
        rooms.radios.append(radio)
    return made


async def until(predicate, timeout=5.0):
    await wait_for(predicate, timeout)


async def test_three_rooms_get_the_same_payload_objects_and_the_source_is_read_once(rooms):
    radio = lolka.AudioBroadcast()
    a, b, c = make_rooms(rooms, radio, 3)
    source = CountingSource(120)
    radio.play(source)
    await until(lambda: all(len(r.real()) >= 100 for r in (a, b, c)))
    for room in (a, b, c):
        assert [index(f) for f in room.real()[:100]] == list(range(100))
        steps = {y.timestamp - x.timestamp for x, y in zip(room.frames[:100], room.frames[1:100])}
        assert steps == {960}
    for fa, fb, fc in zip(a.frames[:100], b.frames[:100], c.frames[:100]):
        assert fa.payload is fb.payload is fc.payload
    await until(lambda: radio.stats()['status'] == 'idle')
    # one read() per packet and the final empty one, not one per room
    assert source.reads == 121
    assert source.cleaned == 1


async def test_late_room_starts_from_the_current_place(rooms):
    radio = lolka.AudioBroadcast()
    (first,) = make_rooms(rooms, radio, 1)
    radio.play(CountingSource(300))
    await until(lambda: radio.stats()['frames_published'] >= 50)
    (late,) = make_rooms(rooms, radio, 1)
    await until(lambda: len(late.real()) >= 5)
    start = index(late.real()[0])
    assert start >= 50
    twin = next(f for f in first.real() if index(f) == start)
    assert abs(late.real()[0].timestamp - twin.timestamp) <= 5 * 960


async def test_leaving_room_gets_a_tail_and_the_others_are_not_affected(rooms):
    radio = lolka.AudioBroadcast()
    a, b, c = make_rooms(rooms, radio, 3)
    ended = []
    radio.play(CountingSource(400), after=ended.append)
    await until(lambda: len(a.real()) >= 20)
    a.track.leave_broadcast()
    mark = len(a.frames)
    seen_b = len(b.real())
    await asyncio.sleep(0.6)
    tail = a.frames[mark:]
    assert len(tail) <= vm.SILENT_FRAMES_SENT
    assert all(f.payload == SILENT for f in tail)
    count = len(a.frames)
    await asyncio.sleep(0.3)
    assert len(a.frames) == count
    for room in (b, c):
        indexes = [index(f) for f in room.real()]
        assert indexes == list(range(indexes[0], indexes[0] + len(indexes)))
        assert len(room.real()) > seen_b
    await asyncio.sleep(0.05)
    assert a.left == [None]
    assert b.left == [] and ended == []
    assert radio.stats()['subscribers'] == 2
    assert a.track.broadcast is None


async def test_broadcast_pause_gives_a_tail_then_nothing_and_resume_goes_on(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    radio.play(CountingSource(600))
    await until(lambda: len(a.real()) >= 20 and len(b.real()) >= 20)
    radio.pause()
    assert radio.is_paused() and not radio.is_playing()
    paused_at = time.monotonic()
    await asyncio.sleep(0.7)
    for room in (a, b):
        assert [f.payload for f in room.frames[-vm.SILENT_FRAMES_SENT :]] == [SILENT] * vm.SILENT_FRAMES_SENT
        assert room.frames[-vm.SILENT_FRAMES_SENT - 1].payload != SILENT
    counts = [len(a.frames), len(b.frames)]
    await asyncio.sleep(0.4)
    assert [len(a.frames), len(b.frames)] == counts
    last = [r.real()[-1] for r in (a, b)]
    pause_length = time.monotonic() - paused_at
    radio.resume()
    await until(lambda: len(a.frames) > counts[0] + 5 and len(b.frames) > counts[1] + 5)
    for room, before, n in zip((a, b), last, counts):
        first = next(f for f in room.frames[n:] if not f.silent)
        assert index(first) == index(before) + 1
        gap = (first.timestamp - before.timestamp) / 48000
        assert abs(gap - pause_length) < 0.2, (gap, pause_length)
        # no holes in the numbers of the frames that were sent
        indexes = [index(f) for f in room.real()]
        assert indexes == list(range(indexes[0], indexes[0] + len(indexes)))


async def test_room_pause_leaves_the_others_and_resumes_from_the_current_place(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    radio.play(CountingSource(600))
    await until(lambda: len(a.real()) >= 20 and len(b.real()) >= 20)
    a.track.pause()
    seen_b = len(b.real())
    last = a.real()[-1]
    await asyncio.sleep(0.6)
    assert len(b.real()) >= seen_b + 25
    mark = len(a.frames)
    await asyncio.sleep(0.2)
    assert len(a.frames) == mark
    assert a.track.is_paused and not a.track.is_playing
    a.track.resume()
    await until(lambda: len(a.real()) > 0 and index(a.real()[-1]) > index(last) + 20)
    first = next(f for f in a.frames[mark:] if not f.silent)
    # the frames played while the room was paused are not caught up
    assert index(first) > index(last) + 20
    assert (first.timestamp - last.timestamp) / 48000 > 0.4
    assert a.left == []


async def test_end_of_source_keeps_the_rooms_subscribed_and_the_next_track_goes_everywhere(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    ended = []
    radio.play(CountingSource(30), after=ended.append)
    await until(lambda: ended == [None])
    await asyncio.sleep(0.4)
    for room in (a, b):
        assert [f.payload for f in room.frames[-vm.SILENT_FRAMES_SENT :]] == [SILENT] * vm.SILENT_FRAMES_SENT
        assert room.track.broadcast is radio
        assert not room.track.is_playing
        assert room.left == []
    assert not radio.is_playing()
    counts = [len(a.frames), len(b.frames)]
    radio.play(CountingSource(40, start=1000))
    await until(lambda: all(index(r.real()[-1]) >= 1030 for r in (a, b)))
    assert all(r.track.is_playing for r in (a, b))
    assert [len(a.frames), len(b.frames)] > counts
    assert ended == [None]


async def test_source_error_goes_to_after_of_the_broadcast_only(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    ended = []
    radio.play(CountingSource(100, error_at=15), after=ended.append)
    await until(lambda: len(ended) == 1)
    assert isinstance(ended[0], RuntimeError)
    await asyncio.sleep(0.4)
    for room in (a, b):
        assert [f.payload for f in room.frames[-vm.SILENT_FRAMES_SENT :]] == [SILENT] * vm.SILENT_FRAMES_SENT
        assert room.left == []
        assert room.track.broadcast is radio
    assert len(ended) == 1


async def test_slow_room_falls_behind_and_jumps_without_slowing_the_others(rooms):
    radio = lolka.AudioBroadcast()
    a, b, slow = make_rooms(rooms, radio, 3)
    radio.play(CountingSource(600))
    await until(lambda: len(slow.real()) >= 10)
    started = time.monotonic()
    slow.stall_until = started + 0.3
    await asyncio.sleep(1.2)
    window = [t for t in a.times if started + 0.1 <= t < started + 1.1]
    assert abs(len(window) - 50) <= 1, len(window)
    window = [t for t in b.times if started + 0.1 <= t < started + 1.1]
    assert abs(len(window) - 50) <= 1, len(window)
    assert slow.track.stats()['broadcast_skipped'] > 0
    assert a.track.stats()['broadcast_skipped'] == 0
    # when it comes back: at most 3 frames per wake-up
    after = [t for t in slow.times if t >= started + 0.25]
    biggest = run = 1
    for x, y in zip(after, after[1:]):
        run = run + 1 if y - x < 0.004 else 1
        biggest = max(biggest, run)
    assert biggest <= vm.MAX_BURST
    indexes = [index(f) for f in slow.real()]
    assert indexes == sorted(indexes) and indexes[-1] > indexes[0] + 30
    assert any(y - x > 1 for x, y in zip(indexes, indexes[1:]))


async def test_no_subscriber_pause_stops_reading_and_resumes_with_a_listener(rooms):
    radio = lolka.AudioBroadcast()
    source = CountingSource(1000)
    radio.play(source)
    await asyncio.sleep(0.4)
    assert source.reads <= _voice_impl.READ_AHEAD_FRAMES + 1
    (room,) = make_rooms(rooms, radio, 1)
    await until(lambda: len(room.real()) >= 10)
    assert radio.stats()['status'] == 'playing'
    room.track.leave_broadcast()
    await until(lambda: radio.stats()['status'] == 'autopaused')
    await asyncio.sleep(0.2)
    reads = source.reads
    published = radio.stats()['frames_published']
    await asyncio.sleep(0.5)
    assert source.reads == reads
    assert radio.stats()['frames_published'] == published
    assert radio.is_playing() and not radio.is_paused()
    (again,) = make_rooms(rooms, radio, 1)
    await until(lambda: len(again.real()) >= 10)
    assert radio.stats()['status'] == 'playing'
    # the file goes on from where it stopped: the next frame is right after the last published one
    assert index(again.real()[0]) >= published


async def test_no_subscriber_pause_with_all_rooms_paused_is_autopaused(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    radio.play(CountingSource(1000))
    await until(lambda: len(a.real()) >= 10)
    a.track.pause()
    b.track.pause()
    await until(lambda: radio.stats()['status'] == 'autopaused')
    assert radio.stats()['active_subscribers'] == 0
    published = radio.stats()['frames_published']
    await asyncio.sleep(0.3)
    assert radio.stats()['frames_published'] == published
    a.track.resume()
    await until(lambda: radio.stats()['status'] == 'playing')
    assert radio.stats()['active_subscribers'] == 1


async def test_no_subscriber_play_keeps_the_clock_running(rooms):
    radio = lolka.AudioBroadcast(no_subscriber='play')
    source = CountingSource(1000)
    radio.play(source)
    (room,) = make_rooms(rooms, radio, 1)
    await until(lambda: len(room.real()) >= 10)
    room.track.leave_broadcast()
    await asyncio.sleep(0.1)
    head = radio.stats()['frames_published']
    await asyncio.sleep(0.5)
    assert radio.stats()['frames_published'] - head >= 20
    assert radio.stats()['status'] == 'playing'
    (late,) = make_rooms(rooms, radio, 1)
    await until(lambda: len(late.real()) >= 5)
    # a room that joins hears the live stream, not what was read earlier
    assert index(late.real()[0]) >= head + 20


async def test_pcm_is_encoded_once_for_all_rooms(rooms, monkeypatch):
    calls = []
    original = vm.PcmOpusEncoder.encode

    def counting(self, pcm, level_dbov=None):
        calls.append(1)
        return original(self, pcm, level_dbov)

    monkeypatch.setattr(vm.PcmOpusEncoder, 'encode', counting)
    radio = lolka.AudioBroadcast()
    a, b, c = make_rooms(rooms, radio, 3)
    ended = []
    radio.play(PCMAudio(io.BytesIO(tone(40))), after=ended.append)
    await until(lambda: ended == [None])
    await asyncio.sleep(0.2)
    assert len(calls) == 40
    for room in (a, b, c):
        assert len(room.real()) >= 38
    for fa, fb in zip(a.frames[:30], b.frames[:30]):
        assert fa.payload is fb.payload


async def test_source_can_be_replaced_without_losing_after_and_rooms(rooms):
    class PCMSource(PCMAudio):
        cleaned = 0

        def cleanup(self):
            type(self).cleaned += 1

    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    ended = []
    original = PCMSource(io.BytesIO(tone(200)))
    radio.play(original, after=ended.append)
    await until(lambda: len(a.real()) >= 10)
    wrapped = PCMVolumeTransformer(original, 0.5)
    radio.source = wrapped
    assert radio.source is wrapped
    seen = len(a.real())
    await until(lambda: len(a.real()) >= seen + 30 and len(b.real()) >= seen + 30)
    assert ended == []
    assert PCMSource.cleaned == 0
    assert a.track.broadcast is radio and b.track.broadcast is radio
    with pytest.raises(TypeError):
        radio.source = object()
    radio.stop()
    await until(lambda: ended == [None])
    assert PCMSource.cleaned == 1


async def test_construction_and_errors():
    with pytest.raises(ValueError):
        lolka.AudioBroadcast(no_subscriber='stop')
    radio = lolka.AudioBroadcast()
    assert radio.stats()['status'] == 'idle'
    assert radio.source is None and radio.voice_clients == []
    assert not radio.is_playing() and not radio.is_paused()
    radio.stop(), radio.pause(), radio.resume()
    with pytest.raises(TypeError):
        radio.play(object())
    with pytest.raises(TypeError):
        radio.play(CountingSource(1), after=5)
    with pytest.raises(ValueError):
        radio.source = CountingSource(1)
    radio.play(CountingSource(1000))
    with pytest.raises(ClientException):
        radio.play(CountingSource(1))
    radio.pause()
    assert radio.is_paused()
    # a paused broadcast may be replaced by a new source, like vc.play() does
    ended = []
    radio.play(CountingSource(5), after=ended.append)
    assert radio.is_playing()
    radio.stop()
    await until(lambda: ended == [None])
    started = lolka.AudioBroadcast(CountingSource(1000))
    assert started.is_playing()
    started.stop()


async def test_voice_client_api():
    vc, _ = make_vc()
    radio = lolka.AudioBroadcast()
    other = lolka.AudioBroadcast()
    left = []
    vc.play(radio, after=left.append)
    track = vc._conn.out_track
    tap = track._tap
    assert vc.broadcast is radio
    assert radio.voice_clients == [vc]
    # the same broadcast again changes nothing
    vc.play(radio)
    assert track._tap is tap
    assert vc.source is None and not vc.is_playing()

    radio.play(CountingSource(1000))
    assert vc.is_playing() and not vc.is_paused()
    assert vc.source is radio.source
    assert track.stats()['broadcast'] is True
    with pytest.raises(ClientException):
        vc.play(other)
    with pytest.raises(ClientException):
        vc.play(PCMAudio(io.BytesIO(b'')))
    with pytest.raises(ClientException):
        vc.source = PCMAudio(io.BytesIO(b''))
    with pytest.raises(TypeError):
        vc.play(radio, after=3)

    vc.pause()
    assert vc.is_paused() and not vc.is_playing()
    assert radio.is_playing()
    vc.resume()
    assert vc.is_playing()
    radio.pause()
    assert vc.is_paused() and not vc.is_playing()
    radio.resume()

    # an AudioSource replaces a subscription to a broadcast that plays nothing
    radio.stop()
    assert not vc.is_playing() and vc.broadcast is radio
    solo = io.BytesIO(tone(50))
    vc.play(PCMAudio(solo))
    await until(lambda: left == [None])
    assert vc.broadcast is None and radio.voice_clients == []
    assert vc.is_playing() and vc.source is not radio.source
    # and the other way round: a broadcast replaces a paused single source
    vc.pause()
    vc.play(other)
    assert vc.broadcast is other and not vc.is_paused()
    vc.stop()
    other.stop()
    assert vc.broadcast is None and other.voice_clients == []


async def test_stop_leaves_with_after_once_and_disconnect_leaves_too():
    vc, _ = make_vc()
    radio = lolka.AudioBroadcast()
    left = []
    vc.play(radio, after=left.append)
    vc.stop()
    vc.stop()
    await until(lambda: left == [None])
    await asyncio.sleep(0.1)
    assert left == [None]
    vc.play(radio, after=left.append)
    await vc.disconnect()
    await until(lambda: left == [None, None])
    assert radio.voice_clients == []


async def test_broadcast_rejects_a_second_loop():
    radio = lolka.AudioBroadcast()
    vc, _ = make_vc()
    vc.play(radio)
    other_loop = asyncio.new_event_loop()
    try:
        track = _voice_impl.SourceAudioTrack()
        with pytest.raises(ClientException):
            track.subscribe(radio._get_station(), SimpleNamespace(loop=other_loop), None)
    finally:
        other_loop.close()
    assert radio.voice_clients == [vc]


async def test_methods_work_from_other_threads_and_after_can_start_the_next_track(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    queue = [CountingSource(25, start=1000), CountingSource(25, start=2000)]
    finished = []

    def nxt(error):
        finished.append(error)
        if queue:
            radio.play(queue.pop(0), after=nxt)

    loop = asyncio.get_running_loop()
    await loop.run_in_executor(None, lambda: radio.play(CountingSource(25), after=nxt))
    await until(lambda: len(finished) == 3, 10)
    await asyncio.sleep(0.3)
    for room in (a, b):
        indexes = [index(f) for f in room.real()]
        assert set(indexes) >= set(range(0, 25)) | set(range(1000, 1025)) | set(range(2000, 2025))

    radio.play(CountingSource(1000, start=3000))
    await until(lambda: len(a.real()) > 100)
    await loop.run_in_executor(None, radio.pause)
    await asyncio.sleep(0.3)
    assert radio.is_paused()
    await loop.run_in_executor(None, radio.resume)
    seen = len(a.real())
    await until(lambda: len(a.real()) > seen + 10)
    await loop.run_in_executor(None, radio.stop)
    await until(lambda: radio.stats()['status'] == 'idle')
    assert a.track.broadcast is radio


async def test_subscription_survives_a_migration_to_another_voice_server():
    vc, _ = make_vc()
    radio = lolka.AudioBroadcast()
    vc.play(radio)
    old = vc._conn
    track = old.out_track
    frames = []

    async def pull():
        while True:
            frames.append(await track.next_frame())

    task = asyncio.ensure_future(pull())
    radio.play(CountingSource(1000))
    await until(lambda: len(frames) >= 20)
    await vc.on_voice_state_update(vsu(2))
    await vc.on_voice_server_update(vserveru('t-room2', 'ep1'))
    await wait_for(lambda: vc._conn is not old and vc._conn.started)
    assert vc._conn.out_track is track
    assert vc.broadcast is radio
    seen = len(frames)
    await until(lambda: len(frames) >= seen + 20)
    task.cancel()
    assert radio.voice_clients == [vc]
    vc.stop()


async def test_stats_of_the_broadcast(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    radio.play(CountingSource(200))
    await until(lambda: len(a.real()) >= 10)
    stats = radio.stats()
    assert stats['status'] == 'playing'
    assert stats['subscribers'] == 2 and stats['active_subscribers'] == 2
    assert stats['frames_published'] >= 10
    assert stats['underruns'] == 0 and stats['resyncs'] == 0
    assert set(stats) == {
        'status', 'subscribers', 'active_subscribers', 'frames_published', 'underruns', 'resyncs', 'queued_frames'
    }


async def test_reader_thread_is_one_per_broadcast(rooms):
    def readers():
        return {t for t in threading.enumerate() if t.name == 'lolka-voice-reader' and t.is_alive()}

    before = readers()
    radio = lolka.AudioBroadcast()
    make_rooms(rooms, radio, 5)
    radio.play(CountingSource(500))
    await asyncio.sleep(0.2)
    assert len(readers() - before) == 1


class DyingSource(CountingSource):
    """Ends like an ffmpeg source whose process died: empty read() and ``_current_error`` set."""

    def __init__(self, count):
        super().__init__(count)
        self._current_error = None

    def read(self):
        data = super().read()
        if not data:
            self._current_error = RuntimeError('ffmpeg died')
        return data


async def test_error_of_a_dead_source_reaches_after_of_the_broadcast_only(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    ended = []
    radio.play(DyingSource(20), after=ended.append)
    await until(lambda: len(ended) == 1)
    assert isinstance(ended[0], RuntimeError) and str(ended[0]) == 'ffmpeg died'
    await asyncio.sleep(0.3)
    assert a.left == [] and b.left == []


async def test_error_of_a_dead_source_reaches_after_of_a_single_play():
    track = _voice_impl.SourceAudioTrack()
    ended = []
    track.set_source(DyingSource(20), ended.append)

    async def drain():
        while True:
            await track.next_frame()

    task = asyncio.ensure_future(drain())
    await until(lambda: len(ended) == 1)
    task.cancel()
    assert isinstance(ended[0], RuntimeError)
    track.stop_source()


async def test_small_frames_survive_a_loop_stall_without_skipping(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    radio.play(CountingSource(600, make=packet_5ms))
    await until(lambda: len(a.real()) >= 100)
    time.sleep(0.06)  # a stall of the event loop: three ticks, twelve 5 ms frames
    await until(lambda: len(a.real()) >= 300 and len(b.real()) >= 300)
    for room in (a, b):
        indexes = [index(f) for f in room.real()]
        assert indexes == list(range(indexes[0], indexes[0] + len(indexes)))
        assert room.track.stats()['broadcast_skipped'] == 0
    assert radio.stats()['resyncs'] == 0


def longest_run(times, gap=0.004):
    biggest = run = 1
    for x, y in zip(times, times[1:]):
        run = run + 1 if y - x < gap else 1
        biggest = max(biggest, run)
    return biggest


@pytest.mark.parametrize('stall', [0.10, 0.16])
async def test_room_catches_up_a_short_lag_by_three_frames_without_holes(rooms, stall):
    radio = lolka.AudioBroadcast()
    fast, slow = make_rooms(rooms, radio, 2)
    radio.play(CountingSource(600))
    await until(lambda: len(slow.real()) >= 10)
    started = time.monotonic()
    slow.stall_until = started + stall
    await asyncio.sleep(1.0)
    indexes = [index(f) for f in slow.real()]
    assert indexes == list(range(indexes[0], indexes[0] + len(indexes)))
    assert slow.track.stats()['broadcast_skipped'] == 0
    assert longest_run([t for t in slow.times if t >= started + stall - 0.01]) <= vm.MAX_BURST


async def test_digital_silence_in_the_middle_is_skipped_per_room(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    ended = []
    source = CountingSource(0)
    source.packets = [packet(i) for i in range(10)] + [SILENT] * 20 + [packet(100 + i) for i in range(10)]
    radio.play(source, after=ended.append)
    await until(lambda: ended == [None])
    await asyncio.sleep(0.3)
    for room in (a, b):
        frames = room.frames
        last_before = max(i for i, f in enumerate(frames) if not f.silent and index(f) < 10)
        first_after = min(i for i, f in enumerate(frames) if not f.silent and index(f) >= 100)
        between = frames[last_before + 1 : first_after]
        assert len(between) == vm.SILENT_FRAMES_SENT and all(f.silent for f in between)
        assert room.track.stats()['silent_skipped'] == 15
        assert frames[first_after].timestamp - frames[last_before].timestamp == 21 * 960  # 20 silent frames of the source and the frame itself


async def test_room_whose_sender_does_not_pull_does_not_count_as_listener(rooms):
    radio = lolka.AudioBroadcast()
    source = CountingSource(1000)
    (room,) = make_rooms(rooms, radio, 1, pull=False)
    radio.play(source)
    await until(lambda: radio.stats()['status'] == 'autopaused')
    await asyncio.sleep(0.4)
    assert radio.stats()['active_subscribers'] == 0 and radio.stats()['subscribers'] == 1
    assert source.reads <= _voice_impl.READ_AHEAD_FRAMES + 1
    room.start()
    await until(lambda: radio.stats()['status'] == 'playing')
    assert radio.stats()['active_subscribers'] == 1
    await until(lambda: len(room.real()) >= 5)


async def test_status_without_listeners_is_autopaused_before_and_after(rooms):
    radio = lolka.AudioBroadcast()
    radio.play(CountingSource(1000))
    assert radio.stats()['status'] == 'autopaused'
    (room,) = make_rooms(rooms, radio, 1)
    await until(lambda: radio.stats()['status'] == 'playing')
    room.track.leave_broadcast()
    assert radio.stats()['status'] == 'autopaused'
    radio.pause()
    assert radio.stats()['status'] == 'paused'
    radio.resume()
    assert radio.stats()['status'] == 'autopaused'
    radio.stop()
    assert radio.stats()['status'] == 'idle'


async def test_tap_frame_does_not_touch_the_frame_of_the_station(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    b.track._sent = 10**6  # another RTP state: another offset than the room a has
    radio.play(CountingSource(100))
    await until(lambda: len(a.real()) >= 60 and len(b.real()) >= 60)
    ring = radio._station._ring
    stamps = [ring.get(i).timestamp for i in range(ring.head - 40, ring.head)]
    assert {y - x for x, y in zip(stamps, stamps[1:])} == {960}
    assert b.frames[0].timestamp >= 10**6
    assert b.frames[0].timestamp - a.frames[0].timestamp > 500000
    for fa, fb in zip(a.frames[:50], b.frames[:50]):
        assert fa.payload is fb.payload
    ring_frame = ring.get(ring.head - 1)
    assert all(ring_frame is not f for f in a.frames + b.frames)


async def test_timestamp_of_a_room_never_goes_back(rooms):
    radio = lolka.AudioBroadcast()
    (room,) = make_rooms(rooms, radio, 1)
    radio.play(CountingSource(300))
    await until(lambda: len(room.real()) >= 20)
    forced = room.track._sent + 50 * 960
    room.track._sent = forced
    mark = len(room.frames)
    await until(lambda: len(room.frames) >= mark + 10)
    after = room.frames[mark:]
    assert after[0].timestamp == forced
    assert {y.timestamp - x.timestamp for x, y in zip(after, after[1:])} == {960}


async def test_slow_start_of_the_source_gives_no_underruns(rooms):
    class SlowStart(CountingSource):
        def read(self):
            if self.reads == 4:
                time.sleep(0.3)
            return super().read()

    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    radio.play(SlowStart(100))
    await until(lambda: len(a.real()) >= 60 and len(b.real()) >= 60)
    assert radio.stats()['underruns'] == 0
    for room in (a, b):
        assert {y.timestamp - x.timestamp for x, y in zip(room.frames[:60], room.frames[1:60])} == {960}


async def test_station_resyncs_after_a_long_stall_of_the_loop(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    radio.play(CountingSource(600))
    await until(lambda: len(a.real()) >= 20)
    time.sleep(0.4)  # twenty ticks lost
    await asyncio.sleep(0.5)
    assert radio.stats()['resyncs'] == 1
    for room in (a, b):
        assert longest_run(room.times[-40:]) <= vm.MAX_BURST
        steps = [y.timestamp - x.timestamp for x, y in zip(room.frames, room.frames[1:])]
        assert max(steps) > 960 * 5  # the time of the stall is a gap in the timestamps


async def test_short_room_pause_does_not_catch_up_the_missed_frames(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    radio.play(CountingSource(600))
    await until(lambda: len(a.real()) >= 20 and len(b.real()) >= 20)
    a.track.pause()
    last = index(a.real()[-1])
    await asyncio.sleep(0.15)  # a lag of seven frames: below the limit where a tap jumps by itself
    a.track.resume()
    mark = len(a.frames)
    await until(lambda: any(not f.silent for f in a.frames[mark:]))
    first = next(f for f in a.frames[mark:] if not f.silent)
    assert index(first) >= last + 6
    assert a.track.stats()['broadcast_skipped'] == 0
