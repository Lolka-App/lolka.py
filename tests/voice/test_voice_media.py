from __future__ import annotations

import math
import struct
import threading
import time

import pytest

from lolka import _voice_media as vm

FRAME_BYTES = vm.FRAME_BYTES


def _expected_ms(config: int) -> float:
    if config < 12:
        return [10, 20, 40, 60][config % 4]
    if config < 16:
        return [10, 20][config % 2]
    return [2.5, 5, 10, 20][config % 4]


@pytest.mark.parametrize('config', range(32))
@pytest.mark.parametrize('code', [0, 1, 2])
def test_toc_frame_duration_and_count(config, code):
    samples, count = vm.opus_packet_info(bytes([(config << 3) | code, 1, 2, 3, 4]))
    assert samples == int(_expected_ms(config) * 48)
    assert count == (1 if code == 0 else 2)


@pytest.mark.parametrize('config', range(32))
def test_toc_code3_frame_count(config):
    ms = _expected_ms(config)
    count = 2
    packet = bytes([(config << 3) | 3, 0x80 | count, 5]) + b'\x01' * 6
    samples, got = vm.opus_packet_info(packet)
    if ms * count > 120:
        assert (samples, got) == (960, 1)
    else:
        assert (samples, got) == (int(ms * 48), count)


def test_invalid_packets_are_one_20ms_frame():
    assert vm.opus_packet_info(b'') == (960, 1)
    assert vm.opus_packet_info(bytes([(31 << 3) | 3])) == (960, 1)  # code 3 without the count byte
    assert vm.opus_packet_info(bytes([(31 << 3) | 3, 0])) == (960, 1)  # zero frames
    assert vm.opus_packet_info(bytes([(11 << 3) | 3, 60])) == (960, 1)  # longer than 120 ms
    packet = bytes([(31 << 3) | 3, 0x80 | 3, 200, 200]) + b'\x00' * 10  # frame longer than the packet
    assert vm.split_opus_packet(packet) == [packet]


TOC_CELT_20 = (31 << 3) | 4  # CELT FB 20 ms, stereo


def _frames(n, size=30):
    return [bytes([i + 1]) * (size + i) for i in range(n)]


def test_split_code1_and_code2():
    a, b = bytes([1]) * 40, bytes([2]) * 40
    packet = bytes([TOC_CELT_20 | 1]) + a + b
    assert vm.split_opus_packet(packet) == [bytes([TOC_CELT_20]) + a, bytes([TOC_CELT_20]) + b]
    a, b = bytes([1]) * 40, bytes([2]) * 17
    packet = bytes([TOC_CELT_20 | 2, len(a)]) + a + b
    assert vm.split_opus_packet(packet) == [bytes([TOC_CELT_20]) + a, bytes([TOC_CELT_20]) + b]
    big = bytes([3]) * 300
    first = bytes([4]) * 300
    # length >= 252 is coded as two bytes: first + 4 * second
    n = 300
    second = (n - 252) // 4
    first_byte = n - 4 * second
    assert first_byte >= 252
    packet = bytes([TOC_CELT_20 | 2, first_byte, second]) + first + big
    assert vm.split_opus_packet(packet) == [bytes([TOC_CELT_20]) + first, bytes([TOC_CELT_20]) + big]


def test_split_code3_cbr_vbr_and_padding():
    frames = [bytes([i + 1]) * 40 for i in range(3)]
    toc = bytes([TOC_CELT_20 | 3])
    expected = [bytes([TOC_CELT_20]) + f for f in frames]
    cbr = toc + bytes([3]) + b''.join(frames)
    assert vm.split_opus_packet(cbr) == expected
    vbr_frames = _frames(3)
    vbr = toc + bytes([0x80 | 3, len(vbr_frames[0]), len(vbr_frames[1])]) + b''.join(vbr_frames)
    assert vm.split_opus_packet(vbr) == [bytes([TOC_CELT_20]) + f for f in vbr_frames]
    padded = toc + bytes([0x80 | 0x40 | 3, 7, len(vbr_frames[0]), len(vbr_frames[1])]) + b''.join(vbr_frames) + b'\x00' * 7
    assert vm.split_opus_packet(padded) == [bytes([TOC_CELT_20]) + f for f in vbr_frames]
    # padding length of 255 means 254 more bytes and the next byte
    pad = 254 + 10
    padded = toc + bytes([0x40 | 3, 255, 10]) + b''.join(frames) + b'\x00' * pad
    assert vm.split_opus_packet(padded) == expected


def test_single_frame_packets_are_not_split():
    single20 = bytes([TOC_CELT_20]) + b'\x07' * 60
    assert vm.split_opus_packet(single20) == [single20]
    silk60 = bytes([(11 << 3) | 4]) + b'\x07' * 90  # SILK WB 60 ms, code 0
    assert vm.split_opus_packet(silk60) == [silk60]
    frames = vm.passthrough_frames(silk60)
    assert len(frames) == 1 and frames[0].payload == silk60 and frames[0].samples == 2880
    ten_ms = bytes([(30 << 3) | 4]) + b'\x07' * 30  # CELT 10 ms
    assert vm.passthrough_frames(ten_ms)[0].samples == 480


def test_two_10ms_frames_are_one_20ms_packet():
    packet = bytes([(30 << 3) | 1]) + b'\x01' * 20 + b'\x02' * 20
    assert vm.split_opus_packet(packet) == [packet]
    assert vm.passthrough_frames(packet)[0].samples == 960


def test_split_of_60ms_celt_keeps_payload_bytes():
    frames = [bytes([i + 1]) * 50 for i in range(3)]
    packet = bytes([TOC_CELT_20 | 3, 0x80 | 3, 50, 50]) + b''.join(frames)
    out = vm.passthrough_frames(packet)
    assert [f.payload for f in out] == [bytes([TOC_CELT_20]) + f for f in frames]
    assert all(f.samples == 960 for f in out)


def test_silence_detection_and_levels():
    for data in (b'\xf8\xff\xfe', b'\xf8', b'\xf8\xff'):
        assert vm.is_silent_opus(data)
        frame = vm.passthrough_frames(data)[0]
        assert frame.silent and frame.level_dbov == -127
    loud = bytes([TOC_CELT_20]) + b'\x01' * 40
    assert not vm.is_silent_opus(loud)
    frame = vm.passthrough_frames(loud)[0]
    assert not frame.silent and frame.level_dbov == -30


def test_opus_headers_are_skipped():
    assert vm.passthrough_frames(b'OpusHead' + bytes(11)) == []
    assert vm.passthrough_frames(b'OpusTags' + bytes(30)) == []


def _tone(frames, left_only=False, amplitude=8000, freq=440):
    out = bytearray()
    for n in range(frames * 960):
        v = int(amplitude * math.sin(2 * math.pi * freq * n / 48000))
        out += struct.pack('<hh', v, 0 if left_only else v)
    return bytes(out)


def _encode_all(encoder, pcm):
    out = []
    for i in range(len(pcm) // FRAME_BYTES):
        out += encoder.encode(pcm[i * FRAME_BYTES : (i + 1) * FRAME_BYTES])
    return out + encoder.flush()


def test_encoder_gives_one_20ms_stereo_packet_per_frame():
    options = vm.EncoderOptions(application='audio', bitrate=128)
    encoder = vm.PcmOpusEncoder(options)
    frames = _encode_all(encoder, _tone(50))
    assert 50 <= len(frames) <= 51
    for frame in frames:
        assert vm.opus_packet_info(frame.payload) == (960, 1)
        assert frame.payload[0] & 0x04, 'stereo flag of the TOC'
        assert frame.samples == 960
    assert any(not f.silent for f in frames)


def test_encoder_applies_play_parameters():
    def run(**kwargs):
        frames = _encode_all(vm.PcmOpusEncoder(vm.EncoderOptions(**kwargs)), _tone(40, freq=5000))
        return frames

    big = run(bitrate=128, fec=False, expected_packet_loss=0.0)
    small = run(bitrate=24, fec=False, expected_packet_loss=0.0)
    assert sum(len(f.payload) for f in small) < sum(len(f.payload) for f in big) / 2
    # bandwidth: the TOC config of the packets (CELT NB = 16..19, CELT FB = 28..31)
    narrow = run(bandwidth='narrow', fec=False, expected_packet_loss=0.0)
    full = run(bandwidth='full', fec=False, expected_packet_loss=0.0)
    assert (narrow[3].payload[0] >> 3) in range(16, 20)
    assert (full[3].payload[0] >> 3) in range(28, 32)
    with_fec = run(fec=True, expected_packet_loss=0.15)
    without_fec = run(fec=False, expected_packet_loss=0.15)
    assert sum(len(f.payload) for f in with_fec) != sum(len(f.payload) for f in without_fec)


def test_encoder_options_mapping_is_clamped():
    options = vm.EncoderOptions(application='weird', bitrate=9999, expected_packet_loss=5, bandwidth='?')
    assert options.application == 'audio'
    assert options.bitrate == 512000
    assert options.packet_loss == 100
    assert options.cutoff == 20000
    assert vm.EncoderOptions(bitrate=1).bitrate == 16000
    assert vm.EncoderOptions(fec=False).codec_options()['fec'] == '0'
    assert vm.EncoderOptions(signal_type='music').codec_options()['frame_duration'] == '20'


def test_encoder_rejects_wrong_frame_size():
    with pytest.raises(ValueError):
        vm.PcmOpusEncoder().encode(b'\x00' * 100)


def test_encoder_digital_silence_is_a_silent_packet():
    # with the defaults (FEC, expected loss) libopus codes silence as an ordinary ~95 byte packet,
    # so silence is taken from the PCM, not from the packet size
    for options in (vm.EncoderOptions(), vm.EncoderOptions(fec=False, expected_packet_loss=0.0)):
        frames = _encode_all(vm.PcmOpusEncoder(options), bytes(FRAME_BYTES * 10))
        assert frames and all(f.silent and f.level_dbov == -127 for f in frames)
    frames = _encode_all(vm.PcmOpusEncoder(), _tone(10))
    assert not any(f.silent for f in frames)


def test_encoder_keeps_stereo():
    from fractions import Fraction

    import av

    frames = _encode_all(vm.PcmOpusEncoder(), _tone(40, left_only=True))
    decoder = av.CodecContext.create('libopus', 'r')
    decoder.sample_rate = 48000
    decoder.layout = 'stereo'
    decoder.open()
    left = right = 0.0
    for frame in frames[5:]:
        packet = av.Packet(frame.payload)
        packet.time_base = Fraction(1, 48000)
        for decoded in decoder.decode(packet):
            samples = struct.unpack('<%dh' % (decoded.samples * 2), bytes(decoded.planes[0])[: decoded.samples * 4])
            left += sum(s * s for s in samples[0::2])
            right += sum(s * s for s in samples[1::2])
    assert left > 0
    assert right < left * 0.01


def test_pcm_level_dbov():
    assert vm.pcm_level_dbov(bytes(FRAME_BYTES)) == -127
    assert vm.pcm_level_dbov(b'') == -127
    assert vm.pcm_level_dbov(_tone(1, amplitude=32767)[:FRAME_BYTES]) in (-3, -4)
    quiet = vm.pcm_level_dbov(_tone(1, amplitude=100)[:FRAME_BYTES])
    assert -55 < quiet < -45


def test_pcm_level_without_audioop(monkeypatch):
    monkeypatch.setattr(vm, 'audioop', None)
    assert vm.pcm_level_dbov(bytes(FRAME_BYTES)) == -127
    assert vm.pcm_level_dbov(_tone(1, amplitude=32767)[:FRAME_BYTES]) in (-3, -4)


def test_frame_queue_blocked_put_does_not_burn_cpu():
    queue = vm.FrameQueue(2)
    assert queue.put(1) and queue.put(2)
    result = []
    started = threading.Event()

    def writer():
        started.set()
        result.append(queue.put(3))

    thread = threading.Thread(target=writer)
    cpu = time.process_time()
    thread.start()
    started.wait()
    time.sleep(1.0)
    assert time.process_time() - cpu < 0.1
    assert thread.is_alive()
    assert queue.get_nowait() == 1
    thread.join(2)
    assert result == [True]
    assert queue.get_nowait() == 2
    assert queue.get_nowait() == 3
    assert queue.get_nowait() is None


def test_frame_queue_close_and_stop_wake_the_writer():
    queue = vm.FrameQueue(1)
    queue.put(1)
    results = []
    stop = threading.Event()

    def writer(should_stop):
        results.append(queue.put(2, should_stop))

    t1 = threading.Thread(target=writer, args=(None,))
    t2 = threading.Thread(target=writer, args=(stop.is_set,))
    t1.start()
    t2.start()
    time.sleep(0.1)
    stop.set()
    queue.wake()
    t2.join(2)
    assert not t2.is_alive()
    queue.close()
    t1.join(2)
    assert not t1.is_alive()
    assert results == [False, False]


def test_frame_ring_and_tap_semantics():
    ring = vm.FrameRing()
    tap = vm.RingTap(ring)
    assert tap.take() is None and not tap.pending
    frames = [vm.OpusFrame(bytes([i % 256]) * 5, 960, -30, False, i * 960) for i in range(300)]
    assert ring.get(0) is None
    for frame in frames[:5]:
        ring.publish(frame)
    assert tap.pending
    assert [tap.take() for _ in range(5)] == frames[:5]
    assert tap.take() is None and tap.skipped == 0
    # the ring keeps the last RING_FRAMES: older indexes are gone, unpublished ones are not there yet
    for frame in frames[5:200]:
        ring.publish(frame)
    assert ring.head == 200
    assert ring.get(200 - vm.RING_FRAMES - 1) is None
    assert ring.get(200 - vm.RING_FRAMES) is frames[200 - vm.RING_FRAMES]
    assert ring.get(199) is frames[199]
    assert ring.get(200) is None and ring.get(-1) is None
    # a lag of TAP_MAX_LAG frames or more jumps to the newest frame and counts the skipped ones
    assert tap.take() is frames[199]
    assert tap.skipped == 194
    assert tap.take() is None
    # a shorter lag is caught up frame by frame
    for frame in frames[200 : 200 + vm.TAP_MAX_LAG]:
        ring.publish(frame)
    assert [tap.take() for _ in range(vm.TAP_MAX_LAG)] == frames[200 : 200 + vm.TAP_MAX_LAG]
    assert tap.skipped == 194
    # seek_head drops everything published so far
    ring.publish(frames[250])
    assert tap.pending
    tap.seek_head()
    assert not tap.pending and tap.take() is None
    ring.publish(frames[251])
    assert tap.take() is frames[251]


def test_tap_lag_is_measured_in_time_not_in_frames():
    ring = vm.FrameRing()
    tap = vm.RingTap(ring)
    # 41 frames of 5 ms: the newest is 200 ms ahead of the first, as ten 20 ms frames
    for i in range(41):
        ring.publish(vm.OpusFrame(bytes([i]) * 5, 240, -30, False, i * 240))
    assert tap.take().payload == bytes([40]) * 5
    assert tap.skipped == 40
    # 39 frames of 5 ms (190 ms) are caught up one by one
    tap.seek_head()
    for i in range(41, 80):
        ring.publish(vm.OpusFrame(bytes([i]) * 5, 240, -30, False, i * 240))
    assert [tap.take().payload[0] for _ in range(39)] == list(range(41, 80))
    assert tap.skipped == 40
