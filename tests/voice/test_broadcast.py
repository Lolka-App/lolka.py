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
import math
import struct
import threading
import time

import pytest

import lolka
from lolka.errors import ClientException
from lolka.player import AudioSource, PCMAudio, PCMVolumeTransformer

from . import fakes
from .fakes import make_vc, packets, vserveru, vsu, wait_for

pytestmark = pytest.mark.asyncio

SILENT = b"\xf8\xff\xfe"
SILENT_RUN = 5  # the tail of silent frames the sender gives after the end of a source


def packet(i):
    # CELT FB 20 ms stereo (TOC 0xFC), the index of the packet is in the payload
    return bytes([0xFC, i >> 8, i & 255]) + b"\x07" * 20


def index(rtp):
    return rtp["payload"][1] * 256 + rtp["payload"][2]


def tone(frames):
    out = bytearray()
    for n in range(frames * 960):
        v = int(8000 * math.sin(2 * math.pi * 440 * n / 48000))
        out += struct.pack("<hh", v, v)
    return bytes(out)


class CountingSource(AudioSource):
    """Opus source with a counter of read() calls; ``start`` shifts the indexes of the packets."""

    def __init__(self, count, start=0, error_at=None):
        self.packets = [packet(start + i) for i in range(count)]
        self.error_at = error_at
        self.reads = 0
        self.cleaned = 0

    def read(self):
        self.reads += 1
        if self.error_at is not None and self.reads > self.error_at:
            raise RuntimeError("boom")
        return self.packets.pop(0) if self.packets else b""

    def cleanup(self):
        self.cleaned += 1

    def is_opus(self):
        return True


class DyingSource(CountingSource):
    """Ends like an ffmpeg source whose process died: empty read() and ``_current_error`` set."""

    def __init__(self, count):
        super().__init__(count)
        self._current_error = None

    def read(self):
        data = super().read()
        if not data:
            self._current_error = RuntimeError("ffmpeg died")
        return data


class Room:
    """A voice client subscribed to the broadcast and a task that collects what it sends."""

    def __init__(self, radio, after="record"):
        self.vc, _ = make_vc()
        self.frames = []
        self.times = []
        self.left = []
        self.task = asyncio.ensure_future(self._run())
        self.vc.play(radio, after=self.left.append if after == "record" else after)

    async def _run(self):
        try:
            while True:
                for rtp in packets(self.vc):
                    self.frames.append(rtp)
                    self.times.append(time.monotonic())
                await asyncio.sleep(0.004)
        except asyncio.CancelledError:
            pass

    def real(self):
        return [f for f in self.frames if f["payload"] != SILENT]

    def tail(self):
        """Silent frames at the end of what the room has got."""
        n = 0
        for f in reversed(self.frames):
            if f["payload"] != SILENT:
                break
            n += 1
        return n

    def close(self):
        self.task.cancel()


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


def make_rooms(rooms, radio, count):
    made = [Room(radio) for _ in range(count)]
    rooms.extend(made)
    if radio not in rooms.radios:
        rooms.radios.append(radio)
        fakes.CREATED.append(radio._get_station())
    return made


async def until(predicate, timeout=5.0):
    await wait_for(predicate, timeout)


async def test_three_rooms_get_the_same_packets_and_the_source_is_read_once(rooms):
    radio = lolka.AudioBroadcast()
    a, b, c = make_rooms(rooms, radio, 3)
    source = CountingSource(120)
    radio.play(source)
    await until(lambda: all(len(r.real()) >= 120 for r in (a, b, c)))
    for room in (a, b, c):
        assert [index(f) for f in room.real()[:120]] == list(range(120))
        steps = {(y["timestamp"] - x["timestamp"]) & 0xFFFFFFFF for x, y in zip(room.frames[:100], room.frames[1:100])}
        assert steps == {960}
    await until(lambda: radio.stats()["status"] == "idle")
    # one read() per packet and the final empty one, not one per room
    assert source.reads == 121
    await until(lambda: source.cleaned >= 1)


async def test_late_room_starts_from_the_current_place(rooms):
    radio = lolka.AudioBroadcast()
    (first,) = make_rooms(rooms, radio, 1)
    radio.play(CountingSource(300))
    await until(lambda: radio.stats()["frames_published"] >= 50)
    (late,) = make_rooms(rooms, radio, 1)
    await until(lambda: len(late.real()) >= 5)
    start = index(late.real()[0])
    assert start >= 50
    # the first room keeps playing from where it was: the late one did not start from the beginning
    assert index(first.real()[-1]) >= start


async def test_leaving_room_gets_a_tail_and_the_others_are_not_affected(rooms):
    radio = lolka.AudioBroadcast()
    a, b, c = make_rooms(rooms, radio, 3)
    ended = []
    radio.play(CountingSource(400), after=ended.append)
    await until(lambda: len(a.real()) >= 20)
    a.vc.stop()
    mark = len(a.frames)
    seen_b = len(b.real())
    await asyncio.sleep(0.6)
    tail = a.frames[mark:]
    assert len(tail) <= SILENT_RUN + 2
    assert all(f["payload"] == SILENT for f in tail)
    count = len(a.frames)
    await asyncio.sleep(0.3)
    assert len(a.frames) == count
    for room in (b, c):
        indexes = [index(f) for f in room.real()]
        assert indexes == list(range(indexes[0], indexes[0] + len(indexes)))
        assert len(room.real()) > seen_b
    await until(lambda: a.left == [None])
    assert b.left == [] and ended == []
    assert radio.stats()["subscribers"] == 2
    assert a.vc.broadcast is None
    assert radio.voice_clients == [b.vc, c.vc]


async def test_broadcast_pause_gives_a_tail_then_nothing_and_resume_goes_on(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    radio.play(CountingSource(600))
    await until(lambda: len(a.real()) >= 20 and len(b.real()) >= 20)
    radio.pause()
    assert radio.is_paused() and not radio.is_playing()
    await asyncio.sleep(0.7)
    for room in (a, b):
        assert room.tail() == SILENT_RUN
    counts = [len(a.frames), len(b.frames)]
    await asyncio.sleep(0.4)
    assert [len(a.frames), len(b.frames)] == counts
    last = [r.real()[-1] for r in (a, b)]
    radio.resume()
    await until(lambda: len(a.frames) > counts[0] + 5 and len(b.frames) > counts[1] + 5)
    for room, before in zip((a, b), last):
        # no holes in the numbers of the frames that were sent
        indexes = [index(f) for f in room.real()]
        assert indexes == list(range(indexes[0], indexes[0] + len(indexes)))
        assert index(room.real()[-1]) > index(before)


async def test_room_pause_leaves_the_others_and_resumes_from_the_current_place(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    radio.play(CountingSource(600))
    await until(lambda: len(a.real()) >= 20 and len(b.real()) >= 20)
    a.vc.pause()
    seen_b = len(b.real())
    last = a.real()[-1]
    await asyncio.sleep(0.6)
    assert len(b.real()) >= seen_b + 25
    await asyncio.sleep(0.1)
    mark = len(a.frames)
    await asyncio.sleep(0.2)
    assert len(a.frames) == mark
    assert a.vc.is_paused() and not a.vc.is_playing()
    a.vc.resume()
    await until(lambda: index(a.real()[-1]) > index(last) + 20)
    # the frames played while the room was paused are not caught up
    first = next(f for f in a.frames[mark:] if f["payload"] != SILENT)
    assert index(first) > index(last) + 20
    assert a.left == []


async def test_end_of_source_keeps_the_rooms_subscribed_and_the_next_track_goes_everywhere(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    ended = []
    radio.play(CountingSource(30), after=ended.append)
    await until(lambda: ended == [None])
    await asyncio.sleep(0.4)
    for room in (a, b):
        assert room.tail() == SILENT_RUN
        assert room.vc.broadcast is radio
        assert not room.vc.is_playing()
        assert room.left == []
    assert not radio.is_playing()
    counts = [len(a.frames), len(b.frames)]
    radio.play(CountingSource(40, start=1000))
    await until(lambda: all(index(r.real()[-1]) >= 1030 for r in (a, b)))
    assert all(r.vc.is_playing() for r in (a, b))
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
        assert room.tail() == SILENT_RUN
        assert room.left == []
        assert room.vc.broadcast is radio
    assert len(ended) == 1


async def test_error_of_a_dead_source_reaches_after_of_the_broadcast_only(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    ended = []
    radio.play(DyingSource(20), after=ended.append)
    await until(lambda: len(ended) == 1)
    assert isinstance(ended[0], RuntimeError) and str(ended[0]) == "ffmpeg died"
    await asyncio.sleep(0.3)
    assert a.left == [] and b.left == []


async def test_error_of_a_dead_source_reaches_after_of_a_single_play():
    vc, _ = make_vc()
    ended = []
    vc.play(DyingSource(20), after=ended.append)
    await until(lambda: len(ended) == 1)
    assert isinstance(ended[0], RuntimeError)


async def test_no_subscriber_pause_stops_reading_and_resumes_with_a_listener(rooms):
    radio = lolka.AudioBroadcast()
    source = CountingSource(1000)
    radio.play(source)
    await until(lambda: radio.stats()["status"] == "autopaused")
    await asyncio.sleep(0.3)
    reads = source.reads
    await asyncio.sleep(0.3)
    assert source.reads == reads and reads < 100
    (room,) = make_rooms(rooms, radio, 1)
    await until(lambda: len(room.real()) >= 10)
    assert radio.stats()["status"] == "playing"
    room.vc.stop()
    await until(lambda: radio.stats()["status"] == "autopaused")
    await asyncio.sleep(0.2)
    published = radio.stats()["frames_published"]
    reads = source.reads
    await asyncio.sleep(0.5)
    assert radio.stats()["frames_published"] == published
    assert source.reads <= reads + 1
    assert radio.is_playing() and not radio.is_paused()
    (again,) = make_rooms(rooms, radio, 1)
    await until(lambda: len(again.real()) >= 10)
    assert radio.stats()["status"] == "playing"
    # the file goes on from where it stopped: the next frame is right after the last published one
    assert index(again.real()[0]) >= published


async def test_no_subscriber_pause_with_all_rooms_paused_is_autopaused(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    radio.play(CountingSource(1000))
    await until(lambda: len(a.real()) >= 10)
    a.vc.pause()
    b.vc.pause()
    await until(lambda: radio.stats()["status"] == "autopaused")
    assert radio.stats()["active_subscribers"] == 0
    await asyncio.sleep(0.1)
    published = radio.stats()["frames_published"]
    await asyncio.sleep(0.3)
    assert radio.stats()["frames_published"] == published
    a.vc.resume()
    await until(lambda: radio.stats()["status"] == "playing")
    assert radio.stats()["active_subscribers"] == 1


async def test_no_subscriber_play_keeps_the_clock_running(rooms):
    radio = lolka.AudioBroadcast(no_subscriber="play")
    source = CountingSource(1000)
    radio.play(source)
    (room,) = make_rooms(rooms, radio, 1)
    await until(lambda: len(room.real()) >= 10)
    room.vc.stop()
    await asyncio.sleep(0.1)
    head = radio.stats()["frames_published"]
    await asyncio.sleep(0.5)
    assert radio.stats()["frames_published"] - head >= 20
    assert radio.stats()["status"] == "playing"
    (late,) = make_rooms(rooms, radio, 1)
    await until(lambda: len(late.real()) >= 5)
    # a room that joins hears the live stream, not what was read earlier
    assert index(late.real()[0]) >= head + 20


async def test_pcm_is_read_and_encoded_once_for_all_rooms(rooms):
    radio = lolka.AudioBroadcast()
    a, b, c = make_rooms(rooms, radio, 3)
    ended = []
    radio.play(PCMAudio(io.BytesIO(tone(40))), after=ended.append)
    await until(lambda: ended == [None])
    await asyncio.sleep(0.2)
    for room in (a, b, c):
        assert len(room.real()) >= 38
    # the payloads are the same bytes in all rooms: one encoder, one packet per frame
    assert [f["payload"] for f in a.real()[:30]] == [f["payload"] for f in b.real()[:30]] == [f["payload"] for f in c.real()[:30]]


async def test_encoder_parameters_of_the_broadcast_reach_the_encoder(rooms):
    radio = lolka.AudioBroadcast()
    radio.play(PCMAudio(io.BytesIO(tone(5))), bitrate=64, signal_type="music", bandwidth="wide")
    fakes.CREATED.append(radio._station)
    info = radio._station.feed.encoder_info()
    assert (info["bitrate"], info["bandwidth"], info["signal"]) == (64000, 1103, 3002)
    radio.stop()


async def test_source_can_be_replaced_without_losing_after_and_rooms(rooms):
    class PCMSource(PCMAudio):
        cleaned = 0

        def cleanup(self):
            type(self).cleaned += 1

    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    ended = []
    original = PCMSource(io.BytesIO(tone(400)))
    radio.play(original, after=ended.append)
    await until(lambda: len(a.real()) >= 10)
    wrapped = PCMVolumeTransformer(original, 0.5)
    radio.source = wrapped
    assert radio.source is wrapped
    seen = len(a.real())
    await until(lambda: len(a.real()) >= seen + 30 and len(b.real()) >= seen + 30)
    assert ended == []
    assert PCMSource.cleaned == 0
    assert a.vc.broadcast is radio and b.vc.broadcast is radio
    with pytest.raises(TypeError):
        radio.source = object()
    radio.stop()
    await until(lambda: ended == [None])
    assert PCMSource.cleaned >= 1


async def test_construction_and_errors():
    with pytest.raises(ValueError):
        lolka.AudioBroadcast(no_subscriber="stop")
    radio = lolka.AudioBroadcast()
    assert radio.stats()["status"] == "idle"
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
    fakes.CREATED.append(radio._station)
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
    fakes.CREATED.append(started._station)
    assert started.is_playing()
    started.stop()


async def test_voice_client_api():
    vc, _ = make_vc()
    radio = lolka.AudioBroadcast()
    other = lolka.AudioBroadcast()
    left = []
    vc.play(radio, after=left.append)
    fakes.CREATED.append(radio._station)
    fakes.CREATED.append(other._get_station())
    assert vc.broadcast is radio
    assert radio.voice_clients == [vc]
    # the same broadcast again changes nothing
    vc.play(radio)
    assert vc._player.feed is radio._station and radio.stats()["subscribers"] == 1
    assert vc.source is None and not vc.is_playing()

    radio.play(CountingSource(1000))
    assert vc.is_playing() and not vc.is_paused()
    assert vc.source is radio.source
    assert vc.stats()["broadcast"] is True
    with pytest.raises(ClientException):
        vc.play(other)
    with pytest.raises(ClientException):
        vc.play(PCMAudio(io.BytesIO(b"")))
    with pytest.raises(ClientException):
        vc.source = PCMAudio(io.BytesIO(b""))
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
    vc.play(PCMAudio(io.BytesIO(tone(50))))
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


async def test_user_after_of_leaving_a_broadcast_may_play_another_one_without_deadlock():
    # the callback runs outside ``_subscribe_lock``: under the lock the nested play() would wait for it forever
    vc, _ = make_vc()
    a, b = lolka.AudioBroadcast(), lolka.AudioBroadcast()
    a.play(CountingSource(1000))
    b.play(CountingSource(1000))
    fakes.CREATED.append(a._station)
    fakes.CREATED.append(b._station)
    outcomes = []

    def after(exc):
        try:
            vc.play(b)
            outcomes.append(exc)
        except BaseException as error:
            outcomes.append(error)

    vc.play(a, after=after)
    assert vc.broadcast is a
    vc.stop()
    await until(lambda: len(outcomes) == 1)
    assert outcomes == [None]
    assert vc.broadcast is b and b.voice_clients == [vc] and a.voice_clients == []
    assert vc.is_playing()
    vc.stop()
    a.stop()
    b.stop()


async def test_stop_leaves_with_after_once_and_disconnect_leaves_too():
    vc, _ = make_vc()
    vc._leave_wait = 0.05
    radio = lolka.AudioBroadcast()
    fakes.CREATED.append(radio._get_station())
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
    assert radio.stats()["subscribers"] == 0


async def test_broadcast_can_be_shared_between_event_loops():
    radio = lolka.AudioBroadcast()
    fakes.CREATED.append(radio._get_station())
    vc, _ = make_vc()
    vc.play(radio)
    results = {}

    def other_loop():
        async def run():
            other, _ = make_vc()
            other.play(radio)
            results["clients"] = len(radio.voice_clients)
            other.stop()

        asyncio.run(run())

    thread = threading.Thread(target=other_loop)
    thread.start()
    await asyncio.get_running_loop().run_in_executor(None, thread.join)
    assert results["clients"] == 2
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
    await until(lambda: radio.stats()["status"] == "idle")
    assert a.vc.broadcast is radio


async def test_subscription_survives_a_migration_to_another_voice_server():
    vc, _ = make_vc()
    radio = lolka.AudioBroadcast()
    fakes.CREATED.append(radio._get_station())
    vc.play(radio)
    radio.play(CountingSource(1000))
    old = vc._conn
    got = []

    async def pull():
        while True:
            got.extend(packets(vc))
            await asyncio.sleep(0.004)

    task = asyncio.ensure_future(pull())
    await until(lambda: len(got) >= 20)
    await vc.on_voice_state_update(vsu(2))
    await vc.on_voice_server_update(vserveru("t-room2", "ep1"))
    await wait_for(lambda: vc._conn is not old and vc._conn.started)
    assert vc.broadcast is radio
    seen = len(got)
    await until(lambda: len(got) >= seen + 20)
    task.cancel()
    assert radio.voice_clients == [vc]
    vc.stop()


async def test_stats_of_the_broadcast(rooms):
    radio = lolka.AudioBroadcast()
    a, b = make_rooms(rooms, radio, 2)
    radio.play(CountingSource(200))
    await until(lambda: len(a.real()) >= 10)
    stats = radio.stats()
    assert stats["status"] == "playing"
    assert stats["subscribers"] == 2 and stats["active_subscribers"] == 2
    assert stats["frames_published"] >= 10
    assert stats["underruns"] == 0 and stats["resyncs"] == 0
    assert set(stats) == {"status", "subscribers", "active_subscribers", "frames_published", "underruns", "resyncs", "queued_frames"}


async def test_reader_thread_is_one_per_broadcast(rooms):
    def readers():
        return {t for t in threading.enumerate() if t.name == "lolka-voice-reader" and t.is_alive()}

    before = readers()
    radio = lolka.AudioBroadcast()
    make_rooms(rooms, radio, 5)
    radio.play(CountingSource(500))
    await asyncio.sleep(0.2)
    assert len(readers() - before) == 1


async def test_digital_silence_in_the_middle_is_skipped_per_room(rooms):
    radio = lolka.AudioBroadcast()
    (room,) = make_rooms(rooms, radio, 1)
    ended = []
    radio.play(PCMAudio(io.BytesIO(tone(10) + bytes(3840 * 30) + tone(10))), after=ended.append)
    await until(lambda: ended == [None])
    await asyncio.sleep(0.3)
    # the silence is not sent: fewer packets than frames, but the timestamps still jump over it
    assert len(room.real()) < 40
    assert room.vc.stats()["silent_skipped"] > 0


async def test_concurrent_play_starts_only_one_source():
    radio = lolka.AudioBroadcast(no_subscriber="play")
    fakes.CREATED.append(radio._get_station())
    barrier = threading.Barrier(8)
    outcomes = []
    sources = [CountingSource(1000) for _ in range(8)]

    def attempt(source):
        barrier.wait()
        try:
            radio.play(source)
            outcomes.append("started")
        except ClientException:
            outcomes.append("busy")

    threads = [threading.Thread(target=attempt, args=(source,)) for source in sources]
    for thread in threads:
        thread.start()
    await asyncio.get_running_loop().run_in_executor(None, lambda: [t.join() for t in threads])
    assert outcomes.count("started") == 1 and outcomes.count("busy") == 7
    winner = next(s for s in sources if s is radio.source)
    await asyncio.sleep(0.1)
    assert radio.source is winner and not any(s.cleaned for s in sources if s is not winner)
    radio.stop()
