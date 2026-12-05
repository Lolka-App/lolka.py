from __future__ import annotations

import asyncio
import io
import math
import struct
import time

import pytest

from lolka import _voice_impl
from lolka import _voice_media as vm
from lolka.player import PCMAudio

pytestmark = pytest.mark.asyncio


def _tone(frames):
    out = bytearray()
    for n in range(frames * 960):
        v = int(8000 * math.sin(2 * math.pi * 440 * n / 48000))
        out += struct.pack('<hh', v, v)
    return bytes(out)


async def test_three_waiters_get_exactly_one_tick_each_and_do_not_drift():
    pacer = vm.Pacer(asyncio.get_running_loop())
    ticks = [[], [], []]

    loop = asyncio.get_running_loop()

    async def run(i):
        for _ in range(100):
            late = await pacer.wait()
            ticks[i].append(pacer.fired)
            # the tick is on the grid t0 + n * 20 ms, and `late` is how far from it we woke up
            assert abs(loop.time() - (pacer.t0 + pacer.fired * 0.02) - late) < 0.05

    await asyncio.gather(*(run(i) for i in range(3)))
    for seen in ticks:
        assert len(seen) == 100
        assert all(b > a for a, b in zip(seen, seen[1:])), 'tick numbers grow strictly'
        # the schedule is absolute; ticks may be skipped after a delay of the loop, never repeated
        assert seen[-1] - seen[0] >= 99
    assert pacer.idle


async def test_late_tick_reports_how_late_it_was():
    pacer = vm.Pacer(asyncio.get_running_loop())
    fut = pacer.wait()
    time.sleep(0.1)  # the event loop is blocked before the tick is delivered
    assert await fut > 0.05


async def test_tick_numbers_follow_the_clock():
    pacer = vm.Pacer(asyncio.get_running_loop())
    await pacer.wait()
    first = pacer.tick()
    await asyncio.sleep(0.5)
    assert abs(pacer.tick() - first - 25) <= 1
    await pacer.wait()
    assert pacer.idle


async def test_one_pacer_per_loop_and_it_does_not_hang_without_waiters():
    loop = asyncio.get_running_loop()
    pacer = vm.get_pacer(loop)
    assert vm.get_pacer() is pacer
    assert pacer.idle
    fut = pacer.wait()
    fut.cancel()
    await asyncio.sleep(0.05)
    assert pacer.idle


async def test_three_tracks_100_frames_each_in_two_seconds():
    tracks = [_voice_impl.SourceAudioTrack() for _ in range(3)]
    pcm = _tone(100)
    for track in tracks:
        track.set_source(PCMAudio(io.BytesIO(pcm)))
    await asyncio.sleep(0.5)  # the readers encode ahead, only the pacing is measured
    counts = [0, 0, 0]

    async def run(i):
        while counts[i] < 100:
            await tracks[i].next_frame()
            counts[i] += 1

    started = time.monotonic()
    await asyncio.wait_for(asyncio.gather(*(run(i) for i in range(3))), 5)
    elapsed = time.monotonic() - started
    assert counts == [100, 100, 100]
    assert abs(elapsed - 2.0) < 0.3, elapsed
    for track in tracks:
        assert track.stats()['resyncs'] == 0
        track.stop_source()
    await asyncio.sleep(0.05)
    assert vm.get_pacer().idle


async def test_blocked_loop_catches_up_by_at_most_3_packets_and_resyncs():
    track = _voice_impl.SourceAudioTrack()
    track.set_source(PCMAudio(io.BytesIO(_tone(120))))
    await asyncio.sleep(0.6)
    times = []

    async def run():
        while True:
            await track.next_frame()
            times.append(time.monotonic())

    task = asyncio.ensure_future(run())
    await asyncio.sleep(0.3)
    time.sleep(0.4)  # a frozen event loop: 20 ticks lost
    await asyncio.sleep(0.5)
    task.cancel()
    stats = track.stats()
    assert stats['resyncs'] == 1
    # no more than MAX_BURST packets in one wake-up
    biggest = run_len = 1
    for a, b in zip(times, times[1:]):
        run_len = run_len + 1 if b - a < 0.004 else 1
        biggest = max(biggest, run_len)
    assert biggest <= vm.MAX_BURST
    track.stop_source()


async def test_short_lag_is_caught_up_without_resync():
    track = _voice_impl.SourceAudioTrack()
    track.set_source(PCMAudio(io.BytesIO(_tone(100))))
    await asyncio.sleep(0.6)
    task = asyncio.ensure_future(_drain(track))
    await asyncio.sleep(0.2)
    time.sleep(0.08)  # four ticks
    await asyncio.sleep(0.3)
    task.cancel()
    assert track.stats()['resyncs'] == 0
    assert track.stats()['bursts'] >= 1
    track.stop_source()


async def _drain(track):
    while True:
        await track.next_frame()


async def test_idle_and_pause_leave_no_timers():
    track = _voice_impl.SourceAudioTrack()
    task = asyncio.ensure_future(_drain(track))
    await asyncio.sleep(0.2)
    assert vm.get_pacer().idle
    track.set_source(PCMAudio(io.BytesIO(_tone(200))))
    await asyncio.sleep(0.2)
    track.pause()
    await asyncio.sleep(0.4)  # the 100 ms tail of silence goes out first
    sent = track.packets_sent
    assert vm.get_pacer().idle
    await asyncio.sleep(0.3)
    assert track.packets_sent == sent
    track.resume()
    await asyncio.sleep(0.2)
    assert track.packets_sent > sent
    task.cancel()
    track.stop_source()


async def test_silence_is_sent_for_100ms_and_then_skipped_but_time_goes_on():
    track = _voice_impl.SourceAudioTrack()
    # 10 tone frames, 40 frames of digital silence, 10 tone frames
    pcm = _tone(10) + bytes(vm.FRAME_BYTES * 40) + _tone(10)
    done = []
    track.set_source(PCMAudio(io.BytesIO(pcm)), done.append)
    frames = []

    async def run():
        while True:
            frames.append(await track.next_frame())

    task = asyncio.ensure_future(run())
    deadline = time.monotonic() + 5
    while not done and time.monotonic() < deadline:
        await asyncio.sleep(0.02)
    assert done == [None]
    await asyncio.sleep(0.4)  # the tail of silence after the end of the source
    task.cancel()
    silent = [f for f in frames if f.silent]
    assert len(silent) == 2 * vm.SILENT_FRAMES_SENT  # in the middle and the tail
    assert track.stats()['silent_skipped'] == 40 - vm.SILENT_FRAMES_SENT
    # (+1: the tail of the encoder delay)
    assert len(frames) in (20 + 2 * vm.SILENT_FRAMES_SENT, 21 + 2 * vm.SILENT_FRAMES_SENT)
    # the RTP timestamp keeps the real time: the gap of the skipped silence is in it
    steps = [b.timestamp - a.timestamp for a, b in zip(frames, frames[1:])]
    assert steps.count(960) >= len(steps) - 3
    assert 960 * (40 - vm.SILENT_FRAMES_SENT + 1) in steps
    assert track.played_frames in (60, 61)


async def test_underrun_skips_time_and_is_counted():
    import threading

    gate = threading.Event()

    class Slow(PCMAudio):
        def __init__(self):
            super().__init__(io.BytesIO(b''))
            self.n = 0

        def read(self):
            self.n += 1
            if self.n == 6:
                gate.wait(5)
            return _tone(1) if self.n < 12 else b''

    track = _voice_impl.SourceAudioTrack()
    track.set_source(Slow())
    task = asyncio.ensure_future(_drain(track))
    await asyncio.sleep(0.5)  # the read-ahead plays out and the 6th read blocks
    assert track.stats()['underruns'] >= 1
    gate.set()
    await asyncio.sleep(0.5)
    task.cancel()
    track.stop_source()


class _TocSource(PCMAudio):
    def __init__(self, packets):
        super().__init__(io.BytesIO(b''))
        self.packets = list(packets)

    def read(self):
        return self.packets.pop(0) if self.packets else b''

    def is_opus(self):
        return True


async def test_pacing_is_by_duration_not_by_packet_count():
    # 5 ms CELT frames (TOC 0xE8): four packets per tick, no bursts and no resyncs
    packet = bytes([0xE8]) + b'\x07' * 30
    assert vm.opus_packet_info(packet) == (240, 1)
    track = _voice_impl.SourceAudioTrack()
    track.set_source(_TocSource([packet] * 400))
    await asyncio.sleep(0.3)
    task = asyncio.ensure_future(_drain(track))
    sent0, ts0 = track.stats()['bytes_sent'], time.monotonic()
    await asyncio.sleep(1.0)
    task.cancel()
    stats = track.stats()
    packets = (stats['bytes_sent'] - sent0) // len(packet)
    samples = packets * 240
    elapsed = time.monotonic() - ts0
    assert abs(samples - 48000 * elapsed) < 48000 * 0.1, (samples, elapsed)
    assert stats['resyncs'] == 0
    assert stats['bursts'] <= stats['late_ticks']
    track.stop_source()


async def test_pause_sends_exactly_five_silent_frames_then_nothing():
    track = _voice_impl.SourceAudioTrack()
    track.set_source(PCMAudio(io.BytesIO(_tone(300))))
    frames = []

    async def run():
        while True:
            frames.append(await track.next_frame())

    task = asyncio.ensure_future(run())
    await asyncio.sleep(0.5)
    track.pause()
    await asyncio.sleep(0.1)
    mark = len(frames)
    await asyncio.sleep(0.6)
    after_pause = [f for f in frames if f.silent]
    assert len(after_pause) == vm.SILENT_FRAMES_SENT
    assert all(f.payload == b'\xf8\xff\xfe' and f.level_dbov == -127 for f in after_pause)
    count = len(frames)
    await asyncio.sleep(0.4)
    assert len(frames) == count
    task.cancel()
    track.stop_source()


async def test_tail_of_silence_goes_out_during_the_warm_up_of_the_next_source():
    import threading

    track = _voice_impl.SourceAudioTrack()
    track.set_source(PCMAudio(io.BytesIO(_tone(300))))
    frames = []

    async def run():
        while True:
            frames.append(await track.next_frame())

    task = asyncio.ensure_future(run())
    await asyncio.sleep(0.4)
    release = threading.Event()

    class Slow(PCMAudio):
        def __init__(self):
            super().__init__(io.BytesIO(b''))
            self.n = 0

        def read(self):
            self.n += 1
            if self.n == 1:
                release.wait(5)
            return _tone(1) if self.n < 100 else b''

    mark = len(frames)
    track.stop_source()
    track.set_source(Slow())
    await asyncio.sleep(0.4)  # the new source is still warming up
    release.set()
    tail = [f for f in frames[mark:] if f.silent]
    assert [f.payload for f in tail] == [b'\xf8\xff\xfe'] * vm.SILENT_FRAMES_SENT
    await asyncio.sleep(0.2)
    assert any(not f.silent for f in frames[mark:])
    task.cancel()
    track.stop_source()



class _Driver:
    def __init__(self, pacer, log, name='d', fail=False):
        self.pacer = pacer
        self.log = log
        self.name = name
        self.fail = fail

    def on_tick(self, tick):
        self.log.append((self.name, tick))
        if self.fail:
            raise RuntimeError('driver failure')


async def test_driver_runs_before_the_waiters_on_every_tick():
    pacer = vm.Pacer(asyncio.get_running_loop())
    log = []
    pacer.add_driver(_Driver(pacer, log))

    async def waiter():
        for _ in range(10):
            await pacer.wait()
            log.append(('waiter', pacer.fired))

    await asyncio.wait_for(waiter(), 3)
    pacer.remove_driver(pacer._drivers[0])
    ticks = [tick for name, tick in log if name == 'waiter']
    assert len(ticks) == 10
    for tick in ticks:
        assert log.index(('d', tick)) < log.index(('waiter', tick))


async def test_timer_runs_for_a_driver_without_waiters_and_stops_without_both():
    pacer = vm.Pacer(asyncio.get_running_loop())
    log = []
    driver = _Driver(pacer, log)
    pacer.add_driver(driver)
    assert not pacer.idle
    await asyncio.sleep(0.5)
    assert 20 <= len(log) <= 27
    ticks = [tick for _, tick in log]
    assert all(b > a for a, b in zip(ticks, ticks[1:]))
    pacer.remove_driver(driver)
    assert pacer.idle
    count = len(log)
    await asyncio.sleep(0.1)
    assert len(log) == count
    # a waiter keeps the timer alive after the driver is gone, then it stops
    fut = pacer.wait()
    pacer.add_driver(driver)
    pacer.remove_driver(driver)
    assert not pacer.idle
    await fut
    assert pacer.idle


async def test_failing_driver_does_not_stop_the_others():
    pacer = vm.Pacer(asyncio.get_running_loop())
    log = []
    bad = _Driver(pacer, log, 'bad', fail=True)
    good = _Driver(pacer, log, 'good')
    pacer.add_driver(bad)
    pacer.add_driver(good)
    await asyncio.sleep(0.3)
    names = [name for name, _ in log]
    assert names.count('bad') >= 10
    assert names.count('good') == names.count('bad')
    pacer.remove_driver(bad)
    pacer.remove_driver(good)
    assert pacer.idle

