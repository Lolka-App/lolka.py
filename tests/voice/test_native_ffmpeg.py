"""FFmpeg-источники под нативным чтением ядра: выбор пути, громкость, код выхода ffmpeg, возврат хвоста Python-чтению.

Подставной ffmpeg (`fake_ffmpeg`) - скрипт на Python: источник задаёт, что он пишет в stdout. Настоящий ffmpeg нужен только
тестам с пометкой `real_ffmpeg`.
"""

from __future__ import annotations

import asyncio
import io
import shutil
import stat
import subprocess
import sys

import pytest

import lolka
from lolka._lolka_voice import native
from lolka.errors import FFmpegProcessError
from lolka.oggparse import OggPage, OggStream
from lolka.player import FFmpegOpusAudio, FFmpegPCMAudio, PCMAudio, PCMVolumeTransformer

from .fakes import FRAME_BYTES, make_vc, packets, wait_for

pytestmark = [pytest.mark.asyncio, pytest.mark.skipif(sys.platform == "win32", reason="подставной ffmpeg - скрипт с shebang")]

real_ffmpeg = pytest.mark.skipif(shutil.which("ffmpeg") is None, reason="нет ffmpeg")

FAKE = r"""#!{python}
import os, sys, time

args = sys.argv[1:]
mode = args[args.index("-i") + 1]
kind, _, rest = mode.partition(":")
FRAME = 3840
if kind == "ramp":
    # кадр i целиком из 16-битного значения i: непрерывность видна по значению
    for i in range(int(rest)):
        os.write(1, (i.to_bytes(2, "little", signed=True)) * (FRAME // 2))
elif kind == "hang":
    os.write(1, b"\x01\x00" * (FRAME // 2))
    time.sleep(60)
elif kind == "data":
    with open(rest, "rb") as f:
        sys.stdout.buffer.write(f.read())
        sys.stdout.buffer.flush()
elif kind == "fail":
    sys.stderr.write("fake failure\n")
    sys.exit(int(rest))
"""


@pytest.fixture
def fake_ffmpeg(tmp_path):
    path = tmp_path / "fake-ffmpeg"
    path.write_text(FAKE.format(python=sys.executable))
    path.chmod(path.stat().st_mode | stat.S_IEXEC)
    return str(path)


def frames_of(data):
    assert len(data) % FRAME_BYTES == 0
    return [int.from_bytes(data[i : i + 2], "little", signed=True) for i in range(0, len(data), FRAME_BYTES)]


def read_all(source):
    out = []
    while True:
        data = source.read()
        if not data:
            return out
        out.append(data)


class SpyReader:
    def __init__(self, real):
        self.real = real
        self.gains = []

    def set_gain(self, gain):
        self.gains.append(gain)
        self.real.set_gain(gain)

    def __getattr__(self, name):
        return getattr(self.real, name)


class OwnRead(FFmpegPCMAudio):
    def read(self):
        return super().read()


class OwnOpusRead(FFmpegOpusAudio):
    def read(self):
        return super().read()


class OwnTransformerRead(PCMVolumeTransformer):
    def read(self):
        return super().read()


# ---- выбор пути


async def test_pcm_source_offers_the_pcm_input(fake_ffmpeg):
    source = FFmpegPCMAudio("hang:1", executable=fake_ffmpeg)
    try:
        ninput = source._lolka_native_input()
        assert ninput.kind == native.PCM_S16LE
        assert ninput.origin is source and ninput.fileobj is source._stdout
        assert ninput.gain == 1.0
    finally:
        source.cleanup()


async def test_opus_source_offers_the_ogg_input(fake_ffmpeg):
    source = FFmpegOpusAudio("hang:1", executable=fake_ffmpeg, codec="copy")
    try:
        ninput = source._lolka_native_input()
        assert ninput.kind == native.OGG_OPUS and ninput.origin is source
    finally:
        source.cleanup()


async def test_volume_transformer_over_pcm_offers_the_input_of_the_original_with_the_volume(fake_ffmpeg):
    original = FFmpegPCMAudio("hang:1", executable=fake_ffmpeg)
    transformer = PCMVolumeTransformer(original, 0.5)
    try:
        ninput = transformer._lolka_native_input()
        assert ninput.kind == native.PCM_S16LE
        assert ninput.origin is original and ninput.gain == 0.5
    finally:
        transformer.cleanup()


async def test_volume_setter_goes_to_the_native_input(fake_ffmpeg):
    original = FFmpegPCMAudio("hang:1", executable=fake_ffmpeg)
    transformer = PCMVolumeTransformer(original)
    try:
        transformer.volume = 0.3  # до первого хука некуда передавать: хук возьмёт текущее
        ninput = transformer._lolka_native_input()
        assert ninput.gain == 0.3
        spy = SpyReader(type("R", (), {"set_gain": lambda self, g: None})())
        ninput._bind(spy)
        transformer.volume = 1.5
        transformer.volume = -3
        assert spy.gains == [0.3, 1.5, 0.0] and ninput.gain == 0.0
    finally:
        transformer.cleanup()


async def test_read_in_python_switches_the_native_path_off(fake_ffmpeg):
    pcm = FFmpegPCMAudio("hang:1", executable=fake_ffmpeg)
    wrapped = PCMVolumeTransformer(FFmpegPCMAudio("hang:1", executable=fake_ffmpeg))
    try:
        assert len(pcm.read()) == FRAME_BYTES and pcm._py_read
        assert pcm._lolka_native_input() is None
        assert len(wrapped.read()) == FRAME_BYTES
        assert wrapped._lolka_native_input() is None
    finally:
        pcm.cleanup()
        wrapped.cleanup()


async def test_opus_read_in_python_switches_the_native_path_off(fake_ffmpeg, tmp_path):
    source = FFmpegOpusAudio("fail:0", executable=fake_ffmpeg, codec="copy")
    try:
        assert source.read() == b""
        assert source._py_read and source._lolka_native_input() is None
    finally:
        source.cleanup()


async def test_subclass_with_its_own_read_stays_in_python(fake_ffmpeg):
    own = OwnRead("hang:1", executable=fake_ffmpeg)
    own_opus = OwnOpusRead("hang:1", executable=fake_ffmpeg, codec="copy")
    under = PCMVolumeTransformer(OwnRead("hang:1", executable=fake_ffmpeg))
    own_transformer = OwnTransformerRead(FFmpegPCMAudio("hang:1", executable=fake_ffmpeg))
    try:
        assert own._lolka_native_input() is None
        assert own_opus._lolka_native_input() is None
        assert under._lolka_native_input() is None
        assert own_transformer._lolka_native_input() is None
    finally:
        for source in (own, own_opus, under, own_transformer):
            source.cleanup()


async def test_other_sources_stay_in_python(fake_ffmpeg):
    nested = PCMVolumeTransformer(PCMVolumeTransformer(FFmpegPCMAudio("hang:1", executable=fake_ffmpeg)))
    over_stream = PCMVolumeTransformer(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES)))
    try:
        assert not hasattr(PCMAudio(io.BytesIO()), "_lolka_native_input")
        assert nested._lolka_native_input() is None
        assert over_stream._lolka_native_input() is None
    finally:
        nested.cleanup()


async def test_source_without_a_descriptor_or_after_cleanup_stays_in_python(fake_ffmpeg):
    source = FFmpegPCMAudio("hang:1", executable=fake_ffmpeg)
    real = source._stdout
    try:
        source._stdout = io.BytesIO()
        assert source._lolka_native_input() is None
        source._stdout = real
        assert source._lolka_native_input() is not None
    finally:
        source._stdout = real
        source.cleanup()
    assert source._lolka_native_input() is None


async def test_core_without_the_binary_is_not_loaded_by_the_hook_import():
    # импорт lolka не грузит ядро: хук импортирует NativeInput лениво
    code = "import sys, lolka; assert 'lolka._lolka_voice._core' not in sys.modules, 'core loaded'; assert 'lolka._lolka_voice.native' not in sys.modules"
    assert subprocess.run([sys.executable, "-c", code], capture_output=True, text=True).returncode == 0


# ---- в плеере


def playback_of(vc):
    return vc._player._playback


async def test_native_reader_plays_the_ffmpeg_pcm_and_after_gets_none(fake_ffmpeg):
    vc, _ = make_vc()
    source = FFmpegPCMAudio("ramp:60", executable=fake_ffmpeg)
    done = []
    vc.play(source, after=done.append)
    assert type(playback_of(vc)).__name__ == "_NativePlayback"
    await wait_for(lambda: done)
    assert done == [None]
    assert source._process is lolka.player.MISSING  # cleanup прошёл до after


async def test_native_reader_reports_the_exit_code_of_ffmpeg(fake_ffmpeg):
    vc, _ = make_vc()
    done = []
    vc.play(FFmpegPCMAudio("fail:3", executable=fake_ffmpeg), after=done.append)
    await wait_for(lambda: done)
    assert len(done) == 1 and isinstance(done[0], FFmpegProcessError)
    assert "FFmpeg exited with code 3" in str(done[0])


async def test_volume_reaches_the_reader_and_wrapping_does_not_replace_it(fake_ffmpeg):
    vc, _ = make_vc()
    original = FFmpegPCMAudio("hang:1", executable=fake_ffmpeg)
    vc.play(original)
    first = playback_of(vc)
    reader = first.reader
    transformer = PCMVolumeTransformer(vc.source, 0.5)
    vc.source = transformer
    second = playback_of(vc)
    assert second is not first and second.reader is reader
    assert second.source is transformer and second.origin is original
    spy = SpyReader(reader)
    transformer._native_input._reader = spy
    transformer.volume = 0.25
    transformer.volume = 3.0
    assert spy.gains == [0.25, 3.0]
    vc.source = transformer.original  # снять обёртку: читатель тот же, громкость 1
    assert playback_of(vc).reader is reader
    vc.stop()
    await wait_for(lambda: original._process is lolka.player.MISSING)


async def test_other_pipe_gets_a_new_reader_and_the_old_source_gets_its_tail_back(fake_ffmpeg):
    vc, _ = make_vc()
    first = FFmpegPCMAudio("ramp:2000", executable=fake_ffmpeg)
    vc.play(first)
    await wait_for(lambda: vc._player.stats()["reader"] and playback_of(vc).reader.result()["bytes_read"] > 0)
    other = FFmpegPCMAudio("hang:1", executable=fake_ffmpeg)
    vc.source = other
    assert playback_of(vc).origin is other
    assert first._py_read
    data = b"".join(read_all(first))
    full = b"".join(i.to_bytes(2, "little", signed=True) * (FRAME_BYTES // 2) for i in range(2000))
    start = full.find(data[: FRAME_BYTES * 3])
    # хвост - непрерывный кусок потока без дыр; он идёт ровно с границы кадра (ядро возвращает неполный кадр в raw), а последний неполный кадр Python-чтение отбрасывает, как и раньше
    assert start > 0 and start % FRAME_BYTES == 0
    assert full[start : start + len(data)] == data
    assert start + len(data) > len(full) - FRAME_BYTES
    first.cleanup()
    vc.stop()


async def test_after_a_python_source_the_next_one_is_read_in_python_and_a_native_one_goes_back_to_python(fake_ffmpeg):
    vc, _ = make_vc()
    done = []
    vc.play(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES * 2000)), after=done.append)
    assert type(playback_of(vc)).__name__ == "_PyPlayback"
    # прежним читает Python-поток, он мог стоять в read() того же пайпа: новый источник тоже идёт Python-путём
    vc.source = FFmpegPCMAudio("ramp:2000", executable=fake_ffmpeg)
    assert type(playback_of(vc)).__name__ == "_PyPlayback"
    vc.stop()
    await wait_for(lambda: done == [None])
    vc.play(FFmpegPCMAudio("ramp:2000", executable=fake_ffmpeg))
    assert type(playback_of(vc)).__name__ == "_NativePlayback"
    vc.source = PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES * 2000))
    assert type(playback_of(vc)).__name__ == "_PyPlayback"
    vc.stop()


# ---- хвост: Python продолжает с того места, где ядро отпустило пайп


async def test_detached_pcm_tail_goes_first_and_the_stream_goes_on(fake_ffmpeg, tmp_path):
    data = b"".join(i.to_bytes(2, "little", signed=True) * (FRAME_BYTES // 2) for i in range(30))
    taken = FRAME_BYTES * 5  # ядро уже отдало эти кадры в очередь
    cut = taken + 1234  # а из пайпа взяло ещё и часть следующего кадра (граница внутри кадра)
    path = tmp_path / "pcm.bin"
    path.write_bytes(data[cut:])
    source = FFmpegPCMAudio(f"data:{path}", executable=fake_ffmpeg)
    try:
        source._lolka_native_detached(data[taken:cut], b"")
        assert source._py_read and source._lolka_native_input() is None
        assert b"".join(read_all(source)) == data[taken:]
    finally:
        source.cleanup()


def ogg_pages(data):
    """(начало, конец) каждой страницы потока."""
    spans = []
    pos = 0
    while pos < len(data):
        assert data[pos : pos + 4] == b"OggS"
        end = pos + 27 + data[pos + 26] + sum(data[pos + 27 : pos + 27 + data[pos + 26]])
        spans.append((pos, end))
        pos = end
    return spans


def ogg_cut(data, spans, k):
    """Сколько пакетов завершено страницами до k-й и какое начало недописанного пакета осталось."""
    done, partial = 0, b""
    for start, end in spans[:k]:
        for chunk, complete in OggPage(io.BytesIO(data[start + 4 : end])).iter_packets():
            partial += chunk
            if complete:
                done += 1
                partial = b""
    return done, partial


def sine_opus(seconds):
    """Ogg Opus настоящего ffmpeg тем же способом, что и FFmpegOpusAudio (libopus детерминирован)."""
    source = FFmpegOpusAudio(f"sine=frequency=440:duration={seconds}", before_options="-f lavfi")
    try:
        return source._stdout.read()
    finally:
        source.cleanup()


def ogg_page(sequence, packets, continued=False, last_open=False):
    """Страница Ogg: `packets` целиком, а при `last_open` последний пакет не закончен (его хвост на следующей странице)."""
    segments = bytearray()
    body = b""
    for number, packet in enumerate(packets):
        body += packet
        full, rest = divmod(len(packet), 255)
        segments += bytes([255]) * full
        if not (last_open and number == len(packets) - 1):
            segments.append(rest)
    header = b"OggS" + bytes([0, 1 if continued else 0]) + (0).to_bytes(8, "little") + (7).to_bytes(4, "little")
    header += sequence.to_bytes(4, "little") + (0).to_bytes(4, "little") + bytes([len(segments)])
    return header + bytes(segments) + body


def spanning_stream():
    """Пакет в 700 байт идёт через две страницы."""
    first, second, third = b"\x01" * 300, bytes(range(256)) * 2 + bytes(188), b"\x03" * 50
    page0 = ogg_page(0, [first, second[:510]], last_open=True)
    page1 = ogg_page(1, [second[510:], third], continued=True)
    return [first, second, third], page0, page1


async def test_oggstream_continues_a_packet_cut_between_pages():
    packets_, page0, page1 = spanning_stream()
    assert list(OggStream(io.BytesIO(page0 + page1)).iter_packets()) == packets_
    # ядро разобрало первую страницу и отдаёт начало недописанного пакета
    assert list(OggStream(io.BytesIO(page1)).iter_packets(packets_[1][:510])) == packets_[1:]
    assert list(OggStream(io.BytesIO(page1)).iter_packets()) != packets_[1:]


async def test_detached_ogg_tail_with_a_packet_cut_between_pages(fake_ffmpeg, tmp_path):
    packets_, page0, page1 = spanning_stream()
    path = tmp_path / "rest.ogg"
    path.write_bytes(page1[20:])
    source = FFmpegOpusAudio(f"data:{path}", executable=fake_ffmpeg, codec="copy")
    try:
        source._lolka_native_detached(page1[:20], packets_[1][:510])
        assert read_all(source) == packets_[1:]
    finally:
        source.cleanup()


@real_ffmpeg
async def test_oggstream_iter_packets_accepts_the_partial_packet():
    data = sine_opus(10)
    expected = list(OggStream(io.BytesIO(data)).iter_packets())
    spans = ogg_pages(data)
    assert len(spans) > 10 and len(expected) > 300
    for k in range(1, len(spans)):
        done, partial = ogg_cut(data, spans, k)
        got = list(OggStream(io.BytesIO(data[spans[k][0] :])).iter_packets(partial))
        assert got == expected[done:], f"page {k}"


@real_ffmpeg
async def test_detached_ogg_tail_goes_first_with_the_partial_packet(fake_ffmpeg, tmp_path):
    data = sine_opus(10)
    expected = list(OggStream(io.BytesIO(data)).iter_packets())
    spans = ogg_pages(data)
    for k in (2, len(spans) // 2, len(spans) - 1):
        done, partial = ogg_cut(data, spans, k)
        mid = spans[k][0] + 7  # непрочитанное ядром кончается внутри страницы, дальше его читает Python
        path = tmp_path / f"rest{k}.bin"
        path.write_bytes(data[mid:])
        source = FFmpegOpusAudio(f"data:{path}", executable=fake_ffmpeg, codec="copy")
        try:
            source._lolka_native_detached(data[spans[k][0] : mid], partial)
            assert source._py_read and source._lolka_native_input() is None
            assert read_all(source) == expected[done:], f"page {k}"
        finally:
            source.cleanup()


# ---- настоящий ffmpeg


async def collect(vc, done, minimum, timeout=10.0):
    """Непустые пакеты в sink, пока не позван after и не набрано `minimum` (пустой Opus-кадр тишины не считается)."""
    got = []
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        got += [p for p in packets(vc) if p["payload"] != b"\xf8\xff\xfe"]
        if done and len(got) >= minimum:
            return got
        assert asyncio.get_running_loop().time() < deadline, f"timed out with {len(got)} packets"
        await asyncio.sleep(0.01)


@real_ffmpeg
@pytest.mark.parametrize("kind", ["pcm", "opus"])
async def test_real_ffmpeg_sine_gives_packets_and_after_none(kind):
    vc, _ = make_vc()
    done = []
    if kind == "pcm":
        source = FFmpegPCMAudio("sine=frequency=440:duration=1", before_options="-f lavfi")
    else:
        source = FFmpegOpusAudio("sine=frequency=440:duration=1", before_options="-f lavfi")
    vc.play(source, after=done.append)
    assert type(playback_of(vc)).__name__ == "_NativePlayback"
    got = await collect(vc, done, 45)
    assert done == [None]
    assert 45 <= len(got) <= 60
    assert source._process is lolka.player.MISSING


@real_ffmpeg
@pytest.mark.parametrize("kind", ["pcm", "opus"])
async def test_real_ffmpeg_broken_input_gives_the_exit_code_in_after(kind, tmp_path):
    vc, _ = make_vc()
    done = []
    bad = tmp_path / "missing.wav"
    source = FFmpegPCMAudio(str(bad)) if kind == "pcm" else FFmpegOpusAudio(str(bad))
    vc.play(source, after=done.append)
    await wait_for(lambda: done, timeout=10)
    assert len(done) == 1 and isinstance(done[0], FFmpegProcessError)
    assert "FFmpeg exited with code" in str(done[0]) and "code 0" not in str(done[0])


@real_ffmpeg
@pytest.mark.parametrize("kind", ["pcm", "opus"])
async def test_real_ffmpeg_stop_gives_after_none_and_kills_the_process(kind):
    vc, _ = make_vc()
    done = []
    if kind == "pcm":
        source = FFmpegPCMAudio("sine=frequency=440:duration=60", before_options="-f lavfi")
    else:
        source = FFmpegOpusAudio("sine=frequency=440:duration=60", before_options="-f lavfi")
    process = source._process
    vc.play(source, after=done.append)
    await wait_for(lambda: playback_of(vc).reader.result()["bytes_read"] > 0)
    vc.stop()
    await wait_for(lambda: done)
    assert done == [None]
    assert process.poll() is not None


@real_ffmpeg
async def test_real_ffmpeg_volume_reaches_the_encoder():
    async def silent_frames(volume, change_to=None):
        """Сколько кадров sender пропустил как тишину (при громкости 0 пакетов в sink нет вовсе)."""
        vc, _ = make_vc()
        done = []
        transformer = PCMVolumeTransformer(FFmpegPCMAudio("sine=frequency=440:duration=1", before_options="-f lavfi"), volume)
        vc.play(transformer, after=done.append)
        assert type(playback_of(vc)).__name__ == "_NativePlayback"
        if change_to is not None:
            transformer.volume = change_to
        await wait_for(lambda: done, timeout=10)
        assert done == [None]
        return vc._player.stats()["silent_skipped"]

    assert await silent_frames(1.0) == 0
    assert await silent_frames(0.0) >= 45
    # громкость, выставленная уже во время игры, тоже доходит (читатель успел взять только начало звука)
    assert await silent_frames(1.0, change_to=0.0) >= 20


@real_ffmpeg
async def test_real_opus_tail_after_replace_source_goes_on_without_a_gap():
    expected = list(OggStream(io.BytesIO(sine_opus(30))).iter_packets())
    vc, _ = make_vc()
    source = FFmpegOpusAudio("sine=frequency=440:duration=30", before_options="-f lavfi")
    vc.play(source)
    await wait_for(lambda: playback_of(vc).reader.result()["packets"] > 0)
    vc.source = PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES * 50))
    assert source._py_read
    tail = read_all(source)
    source.cleanup()
    vc.stop()
    assert 0 < len(tail) < len(expected)
    assert tail == expected[-len(tail) :]

