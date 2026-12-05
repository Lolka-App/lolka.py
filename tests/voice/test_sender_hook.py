from __future__ import annotations

import asyncio
import io
import math
import struct
from fractions import Fraction

import av
import pytest
import pytest_asyncio
from aiortc import RTCConfiguration, RTCPeerConnection

from lolka import _voice_impl
from lolka import _voice_media as vm
from lolka.player import AudioSource, PCMAudio

pytestmark = [pytest.mark.asyncio, pytest.mark.slow]


def _tone(frames, left_only=False, amplitude=8000):
    out = bytearray()
    for n in range(frames * 960):
        v = int(amplitude * math.sin(2 * math.pi * 440 * n / 48000))
        out += struct.pack('<hh', v, 0 if left_only else v)
    return bytes(out)


class OpusSource(AudioSource):
    def __init__(self, packets):
        self.packets = list(packets)

    def read(self):
        return self.packets.pop(0) if self.packets else b''

    def is_opus(self):
        return True


def _opus_packets(frames):
    encoder = vm.PcmOpusEncoder()
    pcm = _tone(frames)
    out = []
    for i in range(frames):
        out += [f.payload for f in encoder.encode(pcm[i * vm.FRAME_BYTES : (i + 1) * vm.FRAME_BYTES])]
    return out


class Loopback:
    """Two aiortc peers in one process: the hooked sender and a receiver that records RTP."""

    def __init__(self, track):
        self.track = track
        self.packets = []
        # without STUN: the test must not depend on the network
        self.sender_pc = RTCPeerConnection(RTCConfiguration(iceServers=[]))
        self.receiver_pc = RTCPeerConnection(RTCConfiguration(iceServers=[]))

    async def start(self):
        sender = self.sender_pc.addTransceiver(self.track, direction='sendonly').sender
        assert vm.install_sender_hook(sender, self.track)
        receiver = self.receiver_pc.addTransceiver('audio', direction='recvonly').receiver
        original = receiver._handle_rtp_packet

        async def record(packet, arrival_time_ms):
            self.packets.append(packet)
            await original(packet, arrival_time_ms)

        receiver._handle_rtp_packet = record
        await self.sender_pc.setLocalDescription(await self.sender_pc.createOffer())
        await self.receiver_pc.setRemoteDescription(self.sender_pc.localDescription)
        await self.receiver_pc.setLocalDescription(await self.receiver_pc.createAnswer())
        await self.sender_pc.setRemoteDescription(self.receiver_pc.localDescription)

    async def close(self):
        await self.sender_pc.close()
        await self.receiver_pc.close()

    async def wait_packets(self, count, timeout=8.0):
        deadline = asyncio.get_running_loop().time() + timeout
        while len(self.packets) < count:
            assert asyncio.get_running_loop().time() < deadline, f'got {len(self.packets)} of {count} packets'
            await asyncio.sleep(0.02)


@pytest_asyncio.fixture
async def loopback():
    track = _voice_impl.SourceAudioTrack()
    lb = Loopback(track)
    await lb.start()
    yield lb
    track.stop_source()
    await lb.close()


async def test_opus_payload_is_byte_identical_with_audio_level_and_960_steps(loopback):
    packets = _opus_packets(30)
    # one packet of digital silence in the middle: audio level 127
    silent = b'\xf8\xff\xfe'
    source = OpusSource(packets[:10] + [silent] + packets[10:])
    loopback.track.set_source(source)
    await loopback.wait_packets(len(packets) + 1)
    got = loopback.packets[: len(packets) + 1]
    assert [p.payload for p in got] == packets[:10] + [silent] + packets[10:]
    levels = [p.extensions.audio_level for p in got]
    assert all(level is not None for level in levels)
    assert [lvl[1] for i, lvl in enumerate(levels) if i != 10] == [30] * len(packets)
    assert levels[10][1] == 127
    steps = {(b.timestamp - a.timestamp) & 0xFFFFFFFF for a, b in zip(got, got[1:])}
    assert steps == {960}
    seqs = [p.sequence_number for p in got]
    assert all((b - a) & 0xFFFF == 1 for a, b in zip(seqs, seqs[1:]))


async def test_no_packets_when_idle_paused_and_after_resume_the_timestamp_jumps(loopback):
    track = loopback.track
    await asyncio.sleep(0.4)
    assert loopback.packets == []  # idle: nothing at all

    track.set_source(OpusSource(_opus_packets(200)))
    await loopback.wait_packets(10)
    track.pause()
    await asyncio.sleep(0.4)  # the tail of silent frames goes out first
    tail = loopback.packets[-5:]
    assert [p.payload for p in tail] == [b'\xf8\xff\xfe'] * 5
    assert [p.extensions.audio_level[1] for p in tail] == [127] * 5
    assert loopback.packets[-6].payload != b'\xf8\xff\xfe'
    count = len(loopback.packets)
    last = loopback.packets[-1]
    await asyncio.sleep(0.6)
    assert len(loopback.packets) == count  # paused: nothing
    track.resume()
    await loopback.wait_packets(count + 3)
    first_after = loopback.packets[count]
    jump = (first_after.timestamp - last.timestamp) & 0xFFFFFFFF
    assert jump >= 0.6 * 48000 * 0.9
    assert (first_after.sequence_number - last.sequence_number) & 0xFFFF == 1
    # and it goes on in the 20 ms pace
    after = loopback.packets[count : count + 3]
    assert {(b.timestamp - a.timestamp) & 0xFFFFFFFF for a, b in zip(after, after[1:])} == {960}


async def test_pcm_source_is_encoded_once_as_stereo(loopback):
    loopback.track.set_source(PCMAudio(io.BytesIO(_tone(40, left_only=True))))
    await loopback.wait_packets(35)
    decoder = av.CodecContext.create('libopus', 'r')
    decoder.sample_rate = 48000
    decoder.layout = 'stereo'
    decoder.open()
    left = right = 0.0
    for packet in loopback.packets[5:35]:
        pkt = av.Packet(packet.payload)
        pkt.time_base = Fraction(1, 48000)
        for decoded in decoder.decode(pkt):
            data = bytes(decoded.planes[0])[: decoded.samples * 4]
            samples = struct.unpack('<%dh' % (decoded.samples * 2), data)
            left += sum(s * s for s in samples[0::2])
            right += sum(s * s for s in samples[1::2])
    assert left > 0
    assert right < left * 0.01
    # real RMS level of the PCM goes into the packets
    levels = [p.extensions.audio_level[1] for p in loopback.packets[:30]]
    assert all(5 <= lvl <= 40 for lvl in levels), levels


async def test_hook_is_an_instance_attribute_and_fallback_recv_gives_av_packets():
    class Sender:
        async def _next_encoded_frame(self, codec, track):
            raise AssertionError('the original must not be called')

    a, b = Sender(), Sender()
    track = _voice_impl.SourceAudioTrack()
    assert vm.install_sender_hook(a, track)
    assert '_next_encoded_frame' in vars(a)
    assert '_next_encoded_frame' not in vars(b)
    assert not vm.install_sender_hook(object(), track)
    assert not vm.install_sender_hook(None, track)
    # the fallback: Opus as av.Packet
    track.set_source(OpusSource(_opus_packets(3)))
    packet = await asyncio.wait_for(track.recv(), 3)
    assert isinstance(packet, av.Packet)
    assert packet.time_base == Fraction(1, 48000)
    track.stop_source()


async def test_hook_returns_encoded_frame_with_negative_dbov_and_raises_on_ended_track():
    from aiortc.mediastreams import MediaStreamError

    class Sender:
        _enabled = True

        async def _next_encoded_frame(self, codec, track):
            raise AssertionError

    sender = Sender()
    track = _voice_impl.SourceAudioTrack()
    vm.install_sender_hook(sender, track)
    track.set_source(OpusSource(_opus_packets(3)))
    frame = await asyncio.wait_for(sender._next_encoded_frame(None, track), 3)
    assert frame.audio_level == -30
    assert frame.payloads and frame.timestamp >= 0
    sender._enabled = False
    assert await asyncio.wait_for(sender._next_encoded_frame(None, track), 3) is None
    track.stop_source()
    track.end()
    with pytest.raises(MediaStreamError):
        await sender._next_encoded_frame(None, track)


async def test_two_senders_on_one_broadcast_share_payload_with_independent_rtp_state():
    import lolka
    from types import SimpleNamespace

    loop = asyncio.get_running_loop()
    radio = lolka.AudioBroadcast()
    tracks = [_voice_impl.SourceAudioTrack(), _voice_impl.SourceAudioTrack()]
    loopbacks = [Loopback(track) for track in tracks]
    for track in tracks:
        track.subscribe(radio._get_station(), SimpleNamespace(loop=loop), None)
    try:
        for lb in loopbacks:
            await lb.start()
        packets = _opus_packets(40)
        silent = b'\xf8\xff\xfe'
        radio.play(OpusSource(packets[:10] + [silent] + packets[10:]))
        for lb in loopbacks:
            await lb.wait_packets(40)
        first, second = ([p for p in lb.packets if p.payload != silent][:30] for lb in loopbacks)
        # the same bytes in both rooms (the beginning may differ by the frames of the warm-up of one of them)
        offset = next(i for i, p in enumerate(second) if p.payload == first[0].payload)
        assert [p.payload for p in first[: 30 - offset]] == [p.payload for p in second[offset:]]
        assert loopbacks[0].packets[0].ssrc != loopbacks[1].packets[0].ssrc
        seqs = [[p.sequence_number for p in lb.packets[:30]] for lb in loopbacks]
        for numbers in seqs:
            assert all((b - a) & 0xFFFF == 1 for a, b in zip(numbers, numbers[1:]))
        assert seqs[0][0] != seqs[1][0] or loopbacks[0].packets[0].timestamp != loopbacks[1].packets[0].timestamp
        for lb in loopbacks:
            levels = [p.extensions.audio_level for p in lb.packets[:30]]
            assert all(level is not None for level in levels)
            assert {level[1] for level in levels if level[1] != 127} == {30}
            assert any(level[1] == 127 for level in levels)
    finally:
        radio.stop()
        for track in tracks:
            track.stop_source()
        for lb in loopbacks:
            await lb.close()
