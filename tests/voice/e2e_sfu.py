"""End-to-end against a real mediasoup SFU (outside the regular pytest run).

Needs ``LOLKA_E2E_SFU_CMD`` with the command of the SFU (the Node version
``node src/index.js`` or the Rust binary), the working directory is
``LOLKA_E2E_SFU_CWD`` (where ``node_modules`` live). The token check of the
backend is faked here (token ``t.<user>.<room>``), like in
``mediasoup-server/rust/scripts/stress.mjs``.

    LOLKA_E2E_SFU_CMD="node src/index.js" LOLKA_E2E_SFU_CWD=/path/to/mediasoup-server \\
        pytest tests/voice/e2e_sfu.py -v

``LOLKA_E2E_IDLE_SECONDS`` (default 20) is how long the bot idles without RTP in the
idle test; run it with 300 to check the five minutes of the plan.
"""

from __future__ import annotations

import asyncio
import math
import os
import shlex
import socket
import struct
import time
from fractions import Fraction

import av
import pytest
import pytest_asyncio
from aiohttp import web

from lolka import _voice_impl
from lolka import _voice_media as vm
from lolka.player import AudioSource, PCMAudio

SFU_CMD = os.environ.get('LOLKA_E2E_SFU_CMD')

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.slow,
    pytest.mark.skipif(not SFU_CMD, reason='LOLKA_E2E_SFU_CMD is not set'),
]


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


@pytest_asyncio.fixture
async def sfu():
    backend_port = _free_port()
    port = _free_port()
    rtc_port = _free_port()

    async def handler(request):
        if request.path.endswith('/validate'):
            _, user, room = (await request.json())['token'].split('.')
            return web.json_response({'valid': True, 'user_id': int(user), 'room_id': room})
        return web.json_response({})

    app = web.Application()
    app.router.add_route('*', '/{tail:.*}', handler)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, '127.0.0.1', backend_port).start()

    env = {
        **os.environ,
        'PORT': str(port),
        'ADMIN_API_KEY': 'e2e',
        'BACKEND_URL': f'http://127.0.0.1:{backend_port}',
        'NUM_WORKERS': '1',
        'RTC_LISTEN_PORT': str(rtc_port),
        'HEARTBEAT_INTERVAL_MS': '1000',
        'TALKING_HOLD_MS': '400',
        # on the loopback the SFU must answer from 127.0.0.1, or aioice rejects the ICE replies
        'LISTEN_IP': '127.0.0.1',
        'ANNOUNCED_IP': '127.0.0.1',
    }
    proc = await asyncio.create_subprocess_exec(
        *shlex.split(SFU_CMD or ''),
        env=env,
        cwd=os.environ.get('LOLKA_E2E_SFU_CWD'),
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    import aiohttp

    async with aiohttp.ClientSession() as http:
        for _ in range(100):
            try:
                async with http.get(f'http://127.0.0.1:{port}/health'):
                    break
            except aiohttp.ClientError:
                await asyncio.sleep(0.1)
        else:
            proc.kill()
            raise RuntimeError('the SFU did not start')
    yield f'ws://127.0.0.1:{port}'
    proc.terminate()
    await proc.wait()
    await runner.cleanup()


class Probe(_voice_impl.VoiceConnection):
    """A VoiceConnection that records its requests, notifications and received RTP."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.requests = []
        self.consume_results = []
        self.notifications = []
        self.packets = []

    async def _request(self, method, data=None):
        result = await super()._request(method, data)
        self.requests.append(method)
        if method == 'consume':
            self.consume_results.append(result)
        return result

    async def _on_notification(self, method, data):
        self.notifications.append((time.monotonic(), method, data))
        await super()._on_notification(method, data)

    def capture(self, track, user_id, producer_id):
        receiver = next(r for r in self.recv_transport._handler.pc.getReceivers() if r.track is track)
        original = receiver._handle_rtp_packet

        async def record(packet, arrival_time_ms):
            self.packets.append((time.monotonic(), packet))
            await original(packet, arrival_time_ms)

        receiver._handle_rtp_packet = record
        asyncio.ensure_future(_drain(track))

    def events(self, name):
        return [t for t, method, _ in self.notifications if method == name]


async def _drain(track):
    try:
        while True:
            await track.recv()
    except Exception:
        return


class OpusSource(AudioSource):
    def __init__(self, packets):
        self.packets = list(packets)

    def read(self):
        return self.packets.pop(0) if self.packets else b''

    def is_opus(self):
        return True


def _tone(frames, left_only=False, amplitude=8000):
    out = bytearray()
    for n in range(frames * 960):
        v = int(amplitude * math.sin(2 * math.pi * 440 * n / 48000))
        out += struct.pack('<hh', v, 0 if left_only else v)
    return bytes(out)


def _opus_packets(frames):
    encoder = vm.PcmOpusEncoder()
    pcm = _tone(frames)
    out = []
    for i in range(frames):
        out += [f.payload for f in encoder.encode(pcm[i * vm.FRAME_BYTES : (i + 1) * vm.FRAME_BYTES])]
    return out


async def _until(predicate, timeout=10.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, 'timed out'
        await asyncio.sleep(0.02)


@pytest_asyncio.fixture
async def pair(sfu):
    bot = Probe(sfu, 't.1.room')
    listener = Probe(sfu, 't.2.room', receive=True)
    listener._on_receive_track = listener.capture
    await bot.start()
    await listener.start()
    # start() does not wait for ICE/DTLS: the first packets would go to a transport that is not up yet
    await _until(lambda: bot.send_transport.connectionState == 'connected', 15)
    await _until(lambda: listener.recv_transport.connectionState == 'connected', 15)
    yield bot, listener
    await bot.close()
    await listener.close()


async def test_bot_does_not_receive_unless_asked(pair):
    bot, listener = pair
    assert not bot.receiving and bot.recv_transport is None
    assert 'getProducers' not in bot.requests and 'consume' not in bot.requests
    recv = [r for r in bot.requests if r == 'createWebRtcTransport']
    assert len(recv) == 1  # only the send transport
    assert listener.receiving and 'consume' in listener.requests


async def test_listener_gets_stereo_audio_level_and_speaking_indicator(pair):
    bot, listener = pair
    params = listener.consume_results[0]['rtpParameters']['codecs'][0]['parameters']
    assert params.get('sprop-stereo') == 1
    assert params.get('usedtx') == 1

    bot.out_track.set_source(PCMAudio(__import__('io').BytesIO(_tone(100, left_only=True))))
    await _until(lambda: len(listener.packets) >= 40)
    assert listener.events('peerTalking')
    levels = [p.extensions.audio_level for _, p in listener.packets[:40]]
    assert all(lvl is not None for lvl in levels)

    decoder = av.CodecContext.create('libopus', 'r')
    decoder.sample_rate = 48000
    decoder.layout = 'stereo'
    decoder.open()
    left = right = 0.0
    for _, packet in listener.packets[5:40]:
        pkt = av.Packet(packet.payload)
        pkt.time_base = Fraction(1, 48000)
        for frame in decoder.decode(pkt):
            data = bytes(frame.planes[0])[: frame.samples * 4]
            samples = struct.unpack('<%dh' % (frame.samples * 2), data)
            left += sum(s * s for s in samples[0::2])
            right += sum(s * s for s in samples[1::2])
    assert left > 0 and right < left * 0.01

    # the source ends: nothing is sent and the speaking indicator goes out
    await _until(lambda: not bot.out_track.is_playing, 5)
    await _until(lambda: listener.events('peerStoppedTalking'), 5)
    count = len(listener.packets)
    await asyncio.sleep(1.0)
    assert len(listener.packets) == count


async def test_opus_passthrough_reaches_the_listener_byte_for_byte(pair):
    bot, listener = pair
    packets = _opus_packets(50)
    bot.out_track.set_source(OpusSource(packets))
    await _until(lambda: len(listener.packets) >= 50)
    got = [p.payload for _, p in listener.packets[:50]]
    assert got == packets[:50]


async def test_pause_sends_nothing_and_resume_goes_on(pair):
    bot, listener = pair
    bot.out_track.set_source(OpusSource(_opus_packets(500)))
    await _until(lambda: len(listener.packets) >= 20)
    bot.out_track.pause()
    await asyncio.sleep(0.3)
    count = len(listener.packets)
    await asyncio.sleep(1.5)
    assert len(listener.packets) == count
    assert listener.events('peerStoppedTalking')
    bot.out_track.resume()
    await _until(lambda: len(listener.packets) >= count + 20)
    stopped = len(listener.events('peerTalking'))
    assert stopped >= 2  # talking again after the pause


async def test_long_idle_keeps_the_transport_alive(pair):
    bot, listener = pair
    idle = float(os.environ.get('LOLKA_E2E_IDLE_SECONDS', '20'))
    closed = []
    bot._on_closed = closed.append
    await asyncio.sleep(idle)
    assert not closed
    assert bot.send_transport.connectionState in ('connected', 'completed')
    bot.out_track.set_source(OpusSource(_opus_packets(30)))
    await _until(lambda: len(listener.packets) >= 20)


def _indexed_packets(count):
    # CELT FB 20 ms stereo (TOC 0xFC), the index of the packet is in the payload
    return [bytes([0xFC, i >> 8, i & 255]) + b'\x07' * 40 for i in range(count)]


@pytest_asyncio.fixture
async def two_rooms(sfu):
    from types import SimpleNamespace

    import lolka

    bots = [Probe(sfu, 't.1.a'), Probe(sfu, 't.2.b')]
    listeners = [Probe(sfu, 't.3.a', receive=True), Probe(sfu, 't.4.b', receive=True)]
    for listener in listeners:
        listener._on_receive_track = listener.capture
    for conn in bots + listeners:
        await conn.start()
    for conn in bots:
        await _until(lambda: conn.send_transport.connectionState == 'connected', 15)
    for conn in listeners:
        await _until(lambda: conn.recv_transport.connectionState == 'connected', 15)
    radio = lolka.AudioBroadcast()
    owner = SimpleNamespace(loop=asyncio.get_running_loop())
    for bot in bots:
        bot.out_track.subscribe(radio._get_station(), owner, None)
    yield radio, bots, listeners
    radio.stop()
    for conn in bots + listeners:
        await conn.close()


def _payloads(listener):
    return [p.payload for _, p in listener.packets if p.payload != b'\xf8\xff\xfe']


async def test_broadcast_two_rooms(two_rooms):
    radio, bots, listeners = two_rooms
    a, b = listeners
    for listener in listeners:
        params = listener.consume_results[0]['rtpParameters']['codecs'][0]['parameters']
        assert params.get('sprop-stereo') == 1

    ended = []
    packets = _indexed_packets(600)
    radio.play(OpusSource(packets), after=ended.append)
    await _until(lambda: len(a.packets) >= 50 and len(b.packets) >= 50)
    started = time.monotonic()
    counts = [len(a.packets), len(b.packets)]
    await asyncio.sleep(2.0)
    elapsed = time.monotonic() - started
    for listener, count in zip(listeners, counts):
        rate = (len(listener.packets) - count) / elapsed
        assert 46 <= rate <= 54, rate
    # the same payload in both rooms: the rooms may start at different packets, the common ones are equal
    by_index = [{(p[1] << 8) | p[2]: p for p in _payloads(listener)} for listener in listeners]
    common = set(by_index[0]) & set(by_index[1])
    assert len(common) >= 80
    assert all(by_index[0][i] == by_index[1][i] for i in common)
    assert listeners[0].events('peerTalking') and listeners[1].events('peerTalking')

    # one room leaves: the other goes on
    bots[0].out_track.leave_broadcast()
    await asyncio.sleep(0.4)
    frozen = len(a.packets)
    before = len(b.packets)
    await asyncio.sleep(1.0)
    assert len(a.packets) == frozen
    assert len(b.packets) - before >= 40
    assert ended == []


async def test_broadcast_end_of_source_silences_both_rooms(two_rooms):
    radio, bots, listeners = two_rooms
    ended = []
    radio.play(OpusSource(_indexed_packets(60)), after=ended.append)
    await _until(lambda: all(len(listener.packets) >= 30 for listener in listeners))
    await _until(lambda: ended == [None], 10)
    await asyncio.sleep(0.5)
    counts = [len(listener.packets) for listener in listeners]
    await asyncio.sleep(1.0)
    assert [len(listener.packets) for listener in listeners] == counts
    for listener in listeners:
        assert listener.events('peerStoppedTalking')
    # the subscription is kept: the next track goes to both rooms
    radio.play(OpusSource(_indexed_packets(60)))
    await _until(lambda: all(len(listener.packets) >= counts[i] + 30 for i, listener in enumerate(listeners)))
