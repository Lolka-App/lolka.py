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
import time

import pytest

import lolka.voice_client as voice_client_module
from lolka.player import AudioSource, PCMAudio, PCMVolumeTransformer

from . import fakes
from .fakes import FRAME_BYTES, make_vc, packets, vserveru, wait_for
import lolka

pytestmark = pytest.mark.asyncio

SILENT = b"\xf8\xff\xfe"


def opus_packet(i):
    # CELT FB 20 ms stereo (TOC 0xFC), the index of the packet is in the payload
    return bytes([0xFC, i >> 8, i & 255]) + b"\x07" * 20


def index(rtp):
    return rtp["payload"][1] * 256 + rtp["payload"][2]


class OpusSource(AudioSource):
    def __init__(self, count, error_at=None):
        self.packets = [opus_packet(i) for i in range(count)]
        self.error_at = error_at
        self.reads = 0
        self.cleaned = threading.Event()

    def read(self):
        self.reads += 1
        if self.error_at is not None and self.reads > self.error_at:
            raise ValueError("boom")
        return self.packets.pop(0) if self.packets else b""

    def is_opus(self):
        return True

    def cleanup(self):
        self.cleaned.set()


class Tracked(AudioSource):
    """PCM source of a constant that counts its reads."""

    def __init__(self, frames=1000):
        self.frames = frames
        self.reads = 0
        self.cleaned = threading.Event()

    def read(self):
        if self.cleaned.is_set() or self.frames <= 0:
            return b""
        self.frames -= 1
        self.reads += 1
        return b"\x01\x00" * (FRAME_BYTES // 2)

    def cleanup(self):
        self.cleaned.set()


async def collect(vc, predicate, timeout=5.0):
    """Packets that reached the send track of the session until ``predicate(packets)``."""
    got = []
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        got += packets(vc)
        if predicate(got):
            return got
        assert asyncio.get_running_loop().time() < deadline, "timed out"
        await asyncio.sleep(0.01)


async def test_imports_without_nacl_davey_aiortc_and_the_native_core():
    code = (
        "import sys\n"
        "sys.modules['nacl'] = None\n"
        "sys.modules['davey'] = None\n"
        "import lolka\n"
        "assert 'nacl' not in [k for k, v in sys.modules.items() if v is not None]\n"
        "assert 'aiortc' not in sys.modules and 'pymediasoup' not in sys.modules\n"
        "assert 'lolka._lolka_voice' not in sys.modules, 'the native core is loaded by import lolka'\n"
        "from lolka import MediaStreamError\n"
        "assert 'lolka._lolka_voice' in sys.modules\n"
        "print(lolka.__version__)\n"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


async def test_media_stream_error_is_missing_quietly_without_the_native_core(monkeypatch):
    import builtins

    real_import = builtins.__import__

    def fake_import(name, globals=None, locals=None, fromlist=(), level=0):
        if level == 1 and name == "_lolka_voice.errors":
            raise ImportError("no native voice core for test-os")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", fake_import)
    assert not hasattr(lolka, "MediaStreamError")
    assert getattr(lolka, "MediaStreamError", "default") == "default"
    with pytest.raises(AttributeError, match="no native voice core"):
        lolka.MediaStreamError


async def test_media_stream_error_is_exported_lazily_by_lolka():
    import lolka
    from lolka._lolka_voice.errors import MediaStreamError

    assert lolka.MediaStreamError is MediaStreamError
    with pytest.raises(AttributeError):
        lolka.NoSuchName


async def test_stop_calls_after():
    vc, _ = make_vc()
    seen = []
    vc.play(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES * 10)), after=seen.append)
    vc.stop()
    await wait_for(lambda: seen == [None])


async def test_play_with_wait_finish_is_not_supported():
    vc, _ = make_vc()
    with pytest.raises(TypeError):
        vc.play(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES)), wait_finish=True)


async def test_play_twice_raises():
    vc, _ = make_vc()
    vc.play(Tracked())
    with pytest.raises(voice_client_module.ClientException, match="Already playing"):
        vc.play(Tracked())


async def test_play_validates_the_arguments():
    vc, _ = make_vc()
    with pytest.raises(TypeError, match="AudioSource"):
        vc.play(object())
    with pytest.raises(TypeError, match="after"):
        vc.play(Tracked(), after=5)
    with pytest.raises(ValueError, match="application"):
        vc.play(Tracked(), application="nope")
    assert not vc.is_playing()


async def test_wrong_encoder_option_does_not_stop_the_current_source():
    vc, _ = make_vc()
    first = Tracked()
    vc.play(first)
    vc.pause()
    with pytest.raises(ValueError, match="bandwidth"):
        vc.play(Tracked(), bandwidth="huge")
    assert vc.is_paused() and vc.source is first and not first.cleaned.is_set()


async def test_opus_source_is_sent_as_is_and_after_comes_once_after_cleanup():
    vc, _ = make_vc()
    source = OpusSource(12)
    done = []
    order = []

    def after(exc):
        order.append(("after", source.cleaned.is_set()))
        done.append(exc)

    vc.play(source, after=after)
    got = await collect(vc, lambda g: done and sum(1 for p in g if p["payload"] != SILENT) >= 12)
    assert [index(p) for p in got if p["payload"] != SILENT] == list(range(12))
    assert done == [None] and order == [("after", True)]
    assert not vc.is_playing()


async def test_pcm_source_is_encoded_with_the_parameters_of_play():
    vc, _ = make_vc()
    done = []
    vc.play(Tracked(30), after=done.append, bitrate=64, signal_type="music")
    got = await collect(vc, lambda g: done and len(g) >= 25)
    assert any(p["payload"] != SILENT for p in got)
    assert vc._player.sender.encoder_info()["bitrate"] == 64000


async def test_read_exception_calls_after_with_it_and_cleans_up():
    vc, _ = make_vc()
    source = OpusSource(50, error_at=3)
    errors = []
    vc.play(source, after=errors.append)
    await wait_for(lambda: errors)
    assert isinstance(errors[0], ValueError)
    assert source.cleaned.is_set()
    assert not vc.is_playing()


async def test_source_setter_wraps_without_cleaning_up_the_old_source():
    vc, _ = make_vc()
    orig = Tracked()
    vc.play(orig)
    await wait_for(lambda: orig.reads > 3)
    vc.source = PCMVolumeTransformer(orig)
    assert isinstance(vc.source, PCMVolumeTransformer)
    await asyncio.sleep(0.2)
    assert not orig.cleaned.is_set()
    assert vc.is_playing()
    before = orig.reads
    await wait_for(lambda: orig.reads > before + 5)
    vc.stop()
    await wait_for(orig.cleaned.is_set)


async def test_source_setter_errors():
    vc, _ = make_vc()
    with pytest.raises(ValueError, match="Not playing"):
        vc.source = Tracked()
    with pytest.raises(TypeError):
        vc.source = object()


async def test_stop_while_paused_cleans_up_the_source():
    vc, _ = make_vc()
    first = Tracked()
    vc.play(first)
    vc.pause()
    vc.stop()
    assert not vc.is_playing()
    await wait_for(first.cleaned.is_set)


async def test_pause_sends_nothing_and_resume_goes_on():
    vc, _ = make_vc()
    vc.play(Tracked())
    await collect(vc, lambda g: len(g) >= 3)
    vc.pause()
    assert vc.is_paused() and not vc.is_playing()
    await asyncio.sleep(0.15)
    packets(vc)
    await asyncio.sleep(0.3)
    assert [p for p in packets(vc) if p["payload"] != SILENT] == []
    vc.resume()
    await collect(vc, lambda g: any(p["payload"] != SILENT for p in g))
    assert vc.is_playing()


async def test_after_runs_outside_the_event_loop_thread():
    vc, _ = make_vc()
    loop_thread = threading.get_ident()
    seen = {}
    done = threading.Event()

    def after(exc):
        seen["thread"] = threading.get_ident()
        done.set()

    vc.play(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES)), after=after)
    await wait_for(done.is_set)
    assert seen["thread"] != loop_thread


async def test_after_may_start_the_next_source_from_its_thread():
    vc, _ = make_vc()
    second_done = threading.Event()
    second = PCMAudio(io.BytesIO(b"\x01\x00" * (FRAME_BYTES // 2) * 2))

    def after_first(exc):
        vc.play(second, after=lambda e: second_done.set())

    vc.play(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES)), after=after_first)
    await wait_for(second_done.is_set)


async def test_after_blocking_on_the_loop_does_not_deadlock():
    # the FAQ recipe: run a coroutine on the bot loop and wait for it in ``after``
    vc, _ = make_vc()
    done = threading.Event()
    ran = []

    async def coro():
        ran.append(1)

    def after(exc):
        asyncio.run_coroutine_threadsafe(coro(), vc.loop).result(timeout=5)
        done.set()

    vc.play(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES)), after=after)
    await wait_for(done.is_set)
    assert ran == [1]


async def test_playback_survives_a_migration_to_another_voice_server():
    vc, _ = make_vc()
    source = Tracked()
    done = []
    vc.play(source, after=done.append)
    await collect(vc, lambda g: len(g) >= 3)
    old = vc._conn
    await vc.on_voice_server_update(vserveru("t2", "ep2"))
    await wait_for(lambda: vc._conn is not old and vc._conn.started)
    assert old.closed and done == []
    assert vc.is_playing() and vc.source is source
    await collect(vc, lambda g: len(g) >= 3)


async def test_disconnect_stops_the_source_and_frees_the_sender():
    vc, _ = make_vc()
    vc._leave_wait = 0.05
    done = []
    vc.play(Tracked(), after=done.append)
    await vc.disconnect()
    await wait_for(lambda: done == [None])
    assert vc._player is None and not vc.is_playing()
    with pytest.raises(voice_client_module.ClientException, match="Not connected"):
        vc.play(Tracked())


async def test_voice_server_update_waits_for_endpoint():
    vc, _ = make_vc()
    vc._connected = False
    await vc.on_voice_server_update({"token": "t", "endpoint": None, "guild_id": "1"})
    assert not vc._server_ready.is_set()
    await vc.on_voice_server_update({"token": "t", "endpoint": "voice.example:443", "guild_id": "1"})
    assert vc._server_ready.is_set()
    assert vc.endpoint == "voice.example:443"
    assert vc.token == "t"


async def test_voice_state_update_without_channel_tears_down():
    vc, _ = make_vc()
    conn = vc._conn
    after = []
    vc.play(Tracked(), after=after.append)
    player = vc._player
    await vc.on_voice_state_update({"session_id": "s", "channel_id": None})
    await wait_for(lambda: not vc.is_connected())
    assert vc.session_id == "s"
    assert conn.closed
    assert vc._player is None and player._closed
    await wait_for(lambda: after == [None])


async def test_release_player_closes_the_native_sender():
    vc, _ = make_vc()
    player = vc._player
    assert not player._closed
    vc._release_player()
    assert player._closed and vc._player is None and vc.broadcast is None
    vc._release_player()  # twice is harmless


async def test_subscribing_without_a_session_raises():
    vc, _ = make_vc()
    vc._conn = None
    vc._connected = True
    radio = lolka.AudioBroadcast()
    fakes.CREATED.append(radio._get_station())
    with pytest.raises(voice_client_module.ClientException, match="Not connected"):
        vc.play(radio)
    assert radio.voice_clients == [] and vc.broadcast is None


async def test_make_conn_builds_a_real_session_with_the_arguments_it_passes():
    # the contract with the real VoiceSession: constructor arguments and attributes the client uses
    from lolka import _lolka_voice as lv

    vc, _ = make_vc()
    vc._lv = lv
    vc._player.close()
    vc._player = None
    session = vc._make_conn("ws://127.0.0.1:1", "tok")
    try:
        assert isinstance(session, lv.VoiceSession)
        assert (session.endpoint, session.token) == ("ws://127.0.0.1:1", "tok")
        assert session.player is vc._player and not session.receiving
        for name in ("start", "close", "request_receive", "stats"):
            assert callable(getattr(session, name))
        assert set(session.stats()) >= {"packets_sent", "receiving", "consumers", "transport_state"}
    finally:
        vc._release_player()


async def test_session_signature_has_every_argument_the_client_passes():
    import inspect

    from lolka import _lolka_voice as lv

    parameters = inspect.signature(lv.VoiceSession.__init__).parameters
    for name in ("endpoint", "token", "player", "receive", "on_closed", "on_track_ended", "on_track", "request_timeout"):
        assert name in parameters, name


async def test_unavailable_native_core_is_reported_by_the_client(monkeypatch):
    import builtins

    real_import = builtins.__import__

    def fake_import(name, globals=None, locals=None, fromlist=(), level=0):
        if level == 1 and "_lolka_voice" in (fromlist or ()):
            raise ImportError("no native voice core for test-os")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", fake_import)
    with pytest.raises(RuntimeError, match="no native voice core for test-os"):
        make_vc()


async def test_concurrent_play_starts_only_one_source():
    vc, _ = make_vc()
    barrier = threading.Barrier(8)
    outcomes = []
    sources = [Tracked() for _ in range(8)]

    def attempt(source):
        barrier.wait()
        try:
            vc.play(source)
            outcomes.append("started")
        except voice_client_module.ClientException:
            outcomes.append("busy")

    threads = [threading.Thread(target=attempt, args=(source,)) for source in sources]
    for thread in threads:
        thread.start()
    await asyncio.get_running_loop().run_in_executor(None, lambda: [t.join() for t in threads])
    assert outcomes.count("started") == 1 and outcomes.count("busy") == 7
    await asyncio.sleep(0.1)
    assert vc.source in sources and sum(1 for s in sources if s.cleaned.is_set()) == 0


async def test_concurrent_subscribe_joins_only_one_broadcast_and_a_failed_one_leaves_no_trace():
    vc, _ = make_vc()
    radios = [lolka.AudioBroadcast() for _ in range(8)]
    for radio in radios:
        radio.play(Tracked())
        fakes.CREATED.append(radio._station)
    barrier = threading.Barrier(8)
    outcomes = []

    def attempt(radio):
        barrier.wait()
        try:
            vc.play(radio)
            outcomes.append("joined")
        except voice_client_module.ClientException:
            outcomes.append("busy")

    threads = [threading.Thread(target=attempt, args=(radio,)) for radio in radios]
    for thread in threads:
        thread.start()
    await asyncio.get_running_loop().run_in_executor(None, lambda: [t.join() for t in threads])
    assert outcomes.count("joined") == 1 and outcomes.count("busy") == 7
    joined = vc.broadcast
    assert joined in radios
    assert [radio for radio in radios if radio.voice_clients] == [joined]
    assert all(radio.stats()["subscribers"] == (1 if radio is joined else 0) for radio in radios)
    vc.play(joined)  # the same broadcast again changes nothing
    assert vc.broadcast is joined and joined.voice_clients == [vc]


async def test_losing_subscriber_does_not_roll_back_the_winner():
    # without the lock: both threads read the previous broadcast (None), A follows, then B sets itself, is refused and
    # puts None over A, so the client plays A while ``vc.broadcast`` is None
    vc, _ = make_vc()
    fast, slow = lolka.AudioBroadcast(), lolka.AudioBroadcast()
    for radio in (fast, slow):
        radio.play(Tracked())
        fakes.CREATED.append(radio._station)

    def delayed(radio, delay):
        original = radio._add_client

        def add(client):
            original(client)
            time.sleep(delay)

        radio._add_client = add

    delayed(fast, 0.002)
    delayed(slow, 0.02)
    barrier = threading.Barrier(2)
    outcomes = {}

    def attempt(name, radio):
        barrier.wait()
        try:
            vc.play(radio)
            outcomes[name] = "joined"
        except voice_client_module.ClientException:
            outcomes[name] = "busy"

    threads = [threading.Thread(target=attempt, args=(name, radio)) for name, radio in (("fast", fast), ("slow", slow))]
    for thread in threads:
        thread.start()
    await asyncio.get_running_loop().run_in_executor(None, lambda: [t.join() for t in threads])
    assert sorted(outcomes.values()) == ["busy", "joined"]
    winner, loser = (fast, slow) if outcomes["fast"] == "joined" else (slow, fast)
    assert vc.broadcast is winner and vc._player.feed is winner._station
    assert winner.voice_clients == [vc] and loser.voice_clients == []


async def test_stop_then_play_again_is_not_undone_by_the_late_after_of_the_first_subscription(monkeypatch):
    # the leave callback of the first subscription runs in its own thread: if it checks between _add_client and the
    # follow of the second play(radio), it used to remove the client from radio.voice_clients
    from lolka._lolka_voice import player as player_module

    def slow_leave(after):
        if after is None:
            return

        def run():
            time.sleep(0.01)
            after(None)

        threading.Thread(target=run, daemon=True).start()

    monkeypatch.setattr(player_module, "dispatch_leave", slow_leave)
    vc, _ = make_vc()
    radio = lolka.AudioBroadcast()
    radio.play(Tracked())
    fakes.CREATED.append(radio._station)
    original = radio._add_client
    calls = []

    def slow_add(client):
        original(client)
        if calls:
            time.sleep(0.03)  # the second subscription
        calls.append(1)

    radio._add_client = slow_add
    vc.play(radio)
    vc.stop()
    vc.play(radio)
    await asyncio.sleep(0.2)
    assert vc.broadcast is radio and radio.voice_clients == [vc]


async def test_play_on_a_player_closed_in_between_raises_not_connected():
    vc, _ = make_vc()
    player = vc._player
    radio = lolka.AudioBroadcast()
    fakes.CREATED.append(radio._get_station())
    original = player.play_if_idle

    def closing(*args, **kwargs):
        player.close()
        return original(*args, **kwargs)

    player.play_if_idle = closing
    with pytest.raises(voice_client_module.ClientException, match="Not connected"):
        vc.play(Tracked())
    player.play_if_idle = original


async def test_subscribe_to_a_player_closed_in_between_rolls_back_and_raises_not_connected():
    vc, _ = make_vc()
    player = vc._player
    radio = lolka.AudioBroadcast()
    radio.play(Tracked())
    fakes.CREATED.append(radio._station)
    original = player.follow_if_idle

    def closing(*args, **kwargs):
        player.close()
        return original(*args, **kwargs)

    player.follow_if_idle = closing
    with pytest.raises(voice_client_module.ClientException, match="Not connected"):
        vc.play(radio)
    assert vc._broadcast is None and radio.voice_clients == []


async def test_follow_and_rollback_are_inside_the_subscribe_lock():
    # the first caller waits 20 ms before the real follow: a lock that covers only the read and the assignment lets
    # the second one read the same ``previous`` and roll the winner back
    vc, _ = make_vc()
    a, b = lolka.AudioBroadcast(), lolka.AudioBroadcast()
    for radio in (a, b):
        radio.play(Tracked())
        fakes.CREATED.append(radio._station)
    original = vc._player.follow_if_idle
    first = []

    def slow_follow(*args, **kwargs):
        if not first:
            first.append(1)
            time.sleep(0.02)
        return original(*args, **kwargs)

    vc._player.follow_if_idle = slow_follow
    barrier = threading.Barrier(2)
    outcomes = {}

    def attempt(name, radio):
        barrier.wait()
        try:
            vc.play(radio)
            outcomes[name] = "joined"
        except voice_client_module.ClientException:
            outcomes[name] = "busy"

    threads = [threading.Thread(target=attempt, args=(name, radio)) for name, radio in (("a", a), ("b", b))]
    for thread in threads:
        thread.start()
    await asyncio.get_running_loop().run_in_executor(None, lambda: [t.join() for t in threads])
    assert sorted(outcomes.values()) == ["busy", "joined"]
    winner, loser = (a, b) if outcomes["a"] == "joined" else (b, a)
    assert vc.broadcast is winner and winner.voice_clients == [vc] and loser.voice_clients == []
