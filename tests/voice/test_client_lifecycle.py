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
import threading

import pytest

import lolka.voice_client as voice_client_module
import lolka
from lolka.player import PCMAudio

from .fakes import FRAME_BYTES, FakeSession, make_vc, remote, vserveru, vsu, wait_for

pytestmark = pytest.mark.asyncio


async def test_move_to_channel_on_the_same_server_rebuilds_the_session():
    vc, _ = make_vc()
    old = vc._conn
    player = vc._player
    await vc.on_voice_state_update(vsu(2))
    await vc.on_voice_server_update(vserveru("t-room2", "ep1"))
    await wait_for(lambda: vc._conn is not old and vc._conn.started)
    assert old.closed
    assert vc._player is player and vc._conn.player is player
    assert vc.is_connected()
    assert vc.channel.id == 2
    assert not vc._room_changed
    vc.play(PCMAudio(io.BytesIO(b"\x01\x00" * FRAME_BYTES)))
    assert vc.is_playing()
    vc.stop()


async def test_token_reissue_in_the_same_room_keeps_the_session():
    vc, _ = make_vc()
    old = vc._conn
    await vc.on_voice_state_update(vsu(1))
    await vc.on_voice_server_update(vserveru("t-new", "ep1"))
    await asyncio.sleep(0.05)
    assert vc._conn is old and not old.closed


async def test_kicked_before_the_move_events_still_migrates():
    vc, _ = make_vc()
    vc._kick_grace = 1.0
    old = vc._conn
    old.kick()
    await asyncio.sleep(0.05)
    assert vc.is_connected()  # waiting for the new room
    await vc.on_voice_state_update(vsu(2))
    await vc.on_voice_server_update(vserveru("t-room2", "ep1"))
    await wait_for(lambda: vc._conn is not old and vc._conn.started)
    await asyncio.sleep(0.1)
    assert vc.is_connected()
    assert not vc._conn.closed


async def test_kicked_without_a_move_tears_the_client_down():
    vc, guild = make_vc()
    vc._kick_grace = 0.05
    vc._leave_wait = 0.05
    done = threading.Event()
    vc.play(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES * 100)), after=lambda e: done.set())
    vc._conn.kick()
    await wait_for(lambda: not vc.is_connected())
    assert not vc.is_playing()
    assert done.wait(2)
    assert guild.states == [None]


async def test_signaling_loss_tears_the_client_down_and_leaves_the_channel():
    vc, guild = make_vc()
    vc._kick_grace = 0.05
    vc._leave_wait = 0.05
    vc._conn.kick("disconnected")
    await wait_for(lambda: not vc.is_connected())
    await wait_for(lambda: guild.states == [None])


async def test_move_during_the_first_connect_migrates_after_start(monkeypatch):
    vc, guild = make_vc()
    vc._conn = None
    vc._connected = False
    vc._state_ready.clear()
    vc._channel_id = 1

    async def start_with_move(self):
        self.started = True
        self.attach()
        await vc.on_voice_state_update(vsu(2))
        await vc.on_voice_server_update(vserveru("t-room2", "ep1"))

    monkeypatch.setattr(FakeSession, "start", start_with_move)
    await vc.on_voice_state_update(vsu(1))
    await vc.on_voice_server_update(vserveru("t1", "ep1"))
    await vc.connect(reconnect=True, timeout=1.0)
    first = vc._conn
    await wait_for(lambda: vc._conn is not first and vc._conn.started)
    assert first.closed
    assert vc.is_connected()
    assert vc.channel.id == 2


async def test_uncached_channel_does_not_trigger_a_rebuild_on_every_state_update():
    vc, _ = make_vc()
    await vc.on_voice_state_update(vsu(7))
    assert vc._room_changed
    vc._room_changed = False
    await vc.on_voice_state_update(vsu(7))
    assert not vc._room_changed


async def test_late_null_voice_state_of_the_previous_session_is_ignored():
    vc, _ = make_vc()
    vc._state_ready.clear()  # a new client that has not seen its first VSU
    await vc.on_voice_state_update(vsu(None))
    await asyncio.sleep(0.05)
    assert vc.is_connected()


async def test_disconnect_waits_for_the_null_voice_state():
    vc, guild = make_vc()
    vc._leave_wait = 2.0
    task = asyncio.ensure_future(vc.disconnect())
    await wait_for(lambda: guild.states == [None])
    await asyncio.sleep(0.1)
    assert not task.done()
    await vc.on_voice_state_update(vsu(None))
    await asyncio.wait_for(task, 1.0)
    assert not vc.is_connected()


async def test_disconnect_does_not_wait_forever_for_the_null_voice_state():
    vc, _ = make_vc()
    vc._leave_wait = 0.1
    await asyncio.wait_for(vc.disconnect(), 1.0)
    assert not vc.is_connected()


async def test_ended_remote_track_is_forgotten():
    vc, _ = make_vc()
    got = []
    vc.on_receive_track = lambda track, uid, pid: got.append(track)
    source = remote(9, "p")
    vc._handle_track(source, 9, "p")
    assert "p" in vc._remote_tracks
    source._end()  # the participant left: the session ends the views and reports the producer
    vc._conn.on_track_ended("p")
    assert "p" not in vc._remote_tracks
    assert got[0].readyState == "ended"


async def test_decoding_runs_only_while_a_view_lives():
    vc, _ = make_vc()
    source = remote(9, "p")
    vc._handle_track(source, 9, "p")  # no callback: nobody reads, nothing is decoded
    assert source.mode == 0
    views = []
    vc.on_receive_track = lambda track, uid, pid: views.append(track)
    assert len(views) == 1 and source.mode == 1
    views[0].stop()
    assert source.mode == 0
    vc.on_receive_track = None
    assert source.mode == 0 and "p" in vc._remote_tracks


async def test_user_id_is_an_int_on_every_delivery():
    vc, _ = make_vc()
    seen = []
    vc.on_receive_track = lambda track, uid, pid: seen.append(uid)
    vc._handle_track(remote("42", "p1"), "42", "p1")
    vc.on_receive_track = lambda track, uid, pid: seen.append(uid)
    assert seen == [42, 42] and all(type(u) is int for u in seen)


async def test_dict_payload_with_the_current_channel_does_not_migrate():
    vc, _ = make_vc()
    old = vc._conn
    for _ in range(3):
        await vc.on_voice_state_update({"session_id": "s2", "channel_id": "1"})
        await vc.on_voice_server_update(vserveru("t-reissued", "ep1"))
    await asyncio.sleep(0.05)
    assert not vc._room_changed
    assert vc._conn is old and not old.closed
    assert vc.session_id == "s2"
    assert vc.channel.id == 1


async def test_kicked_without_vsu_disconnects_through_the_public_api():
    vc, guild = make_vc()
    vc._kick_grace = 0.05
    vc._leave_wait = 0.05
    conn = vc._conn
    conn.kick()
    await wait_for(lambda: not vc.is_connected())
    assert conn.closed
    assert vc._conn is None
    assert guild.states == [None]


async def test_voice_client_keeps_the_discord_py_public_api():
    for name in (
        "connect", "disconnect", "move_to", "play", "stop", "pause", "resume",
        "is_playing", "is_paused", "is_connected", "wait_until_connected",
        "latency", "average_latency", "guild", "user", "source",
        "session_id", "token", "endpoint", "ssrc", "mode", "secret_key", "ws",
        "timeout", "voice_privacy_code", "supported_modes", "warn_nacl", "warn_dave",
        "checked_add", "send_audio_packet", "on_voice_state_update", "stats", "on_receive_track",
        "on_voice_server_update", "cleanup",
    ):
        assert hasattr(voice_client_module.VoiceClient, name), name
    assert lolka.VoiceClient is voice_client_module.VoiceClient


async def test_voice_client_webrtc_stubs():
    vc, _ = make_vc()
    assert vc.ssrc == 0
    assert vc.mode == "webrtc"
    assert vc.secret_key == []
    assert vc.ws is None
    assert vc.voice_privacy_code is None
    assert vc.supported_modes == ()
    with pytest.raises(lolka.ClientException, match="use play"):
        vc.send_audio_packet(b"data")


async def test_play_without_a_connection_raises_client_exception():
    vc, _ = make_vc()
    vc._connected = True
    vc._conn = None
    with pytest.raises(lolka.ClientException, match="Not connected"):
        vc.play(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES)))


async def test_receiving_is_off_by_default():
    vc, _ = make_vc()
    assert vc._conn.kwargs["receive"] is False
    assert vc._conn.receive_requests == 0
    assert vc.on_receive_track is None


async def test_assigning_on_receive_track_after_connect_turns_receiving_on_and_hands_over_the_present():
    vc, _ = make_vc()
    conn = vc._conn
    conn.add_participant(5, "p1")
    conn.add_participant(6, "p2")
    got = []
    vc.on_receive_track = lambda track, uid, pid: got.append((uid, pid))
    assert conn.receive_requests == 1
    assert sorted(got) == [(5, "p1"), (6, "p2")]
    # a second assignment is harmless: the session is asked again and hands nothing over twice
    vc.on_receive_track = lambda track, uid, pid: None
    assert conn.receive_requests == 2 and sorted(got) == [(5, "p1"), (6, "p2")]


async def test_assigning_none_does_not_turn_receiving_on():
    vc, _ = make_vc()
    vc.on_receive_track = None
    assert vc._conn.receive_requests == 0


async def test_callback_assigned_after_receiving_was_on_gets_the_known_tracks():
    vc, _ = make_vc()
    vc._handle_track(remote(9, "known"), 9, "known")
    got = []
    vc.on_receive_track = lambda track, uid, pid: got.append(pid)
    assert got == ["known"]


async def test_on_receive_track_can_be_assigned_from_another_thread():
    vc, _ = make_vc()
    loop = asyncio.get_running_loop()
    await loop.run_in_executor(None, lambda: setattr(vc, "on_receive_track", lambda *a: None))
    await wait_for(lambda: vc._conn.receive_requests == 1)


async def test_migration_keeps_receiving_only_when_it_is_needed():
    vc, _ = make_vc()
    await vc.on_voice_server_update(vserveru("t2", "ep2"))
    await wait_for(lambda: len(FakeSession.instances) == 2 and FakeSession.instances[1].started)
    assert FakeSession.instances[1].kwargs["receive"] is False

    vc.on_receive_track = lambda *a: None
    await vc.on_voice_server_update(vserveru("t3", "ep3"))
    await wait_for(lambda: len(FakeSession.instances) == 3 and FakeSession.instances[2].started)
    assert FakeSession.instances[2].kwargs["receive"] is True

    vc.on_receive_track = None
    await vc.on_voice_server_update(vserveru("t4", "ep4"))
    await wait_for(lambda: len(FakeSession.instances) == 4 and FakeSession.instances[3].started)
    assert FakeSession.instances[3].kwargs["receive"] is False


async def test_pause_and_resume_work_from_another_thread():
    vc, _ = make_vc()
    vc.play(PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES * 50)))
    loop = asyncio.get_running_loop()
    await loop.run_in_executor(None, vc.pause)
    assert vc.is_paused()
    await loop.run_in_executor(None, vc.resume)
    assert vc.is_playing() and not vc.is_paused()
    vc.stop()


async def test_play_parameters_reach_the_encoder():
    vc, _ = make_vc()
    vc.play(
        PCMAudio(io.BytesIO(b"\x00" * FRAME_BYTES * 5)),
        application="voip",
        bitrate=64,
        fec=False,
        expected_packet_loss=0.3,
        bandwidth="wide",
        signal_type="voice",
    )
    info = vc._player.sender.encoder_info()
    assert (info["application"], info["bitrate"], info["fec"], info["packet_loss"], info["bandwidth"], info["signal"]) == (
        2048,
        64000,
        0,
        30,
        1103,
        3001,
    )
    vc.stop()


async def test_stats_returns_the_connection_counters_or_nothing():
    vc, _ = make_vc()
    assert vc.stats()["receiving"] is False
    vc._conn = None
    assert vc.stats() == {}


async def test_replaced_callback_gets_the_known_tracks_and_nothing_twice():
    vc, _ = make_vc()
    first, second = [], []
    vc.on_receive_track = lambda track, uid, pid: first.append(pid)
    vc._handle_track(remote(9, "p1"), 9, "p1")
    assert first == ["p1"]
    vc.on_receive_track = lambda track, uid, pid: second.append(pid)
    assert second == ["p1"]
    vc.on_receive_track = vc.on_receive_track  # the same callback again: no replay
    assert second == ["p1"]


async def test_assignment_from_another_thread_does_not_deliver_twice():
    vc, _ = make_vc()
    vc._handle_track(remote(9, "p1"), 9, "p1")
    got = []
    loop = asyncio.get_running_loop()
    await loop.run_in_executor(None, lambda: setattr(vc, "on_receive_track", lambda t, u, p: got.append(p)))
    vc._handle_track(remote(10, "p2"), 10, "p2")
    await wait_for(lambda: "p1" in got)
    await asyncio.sleep(0.1)
    assert sorted(got) == ["p1", "p2"]


async def test_same_bound_method_assigned_twice_does_not_replay():
    class Cog:
        def __init__(self):
            self.got = []

        def on_track(self, track, uid, pid):
            self.got.append(pid)

    vc, _ = make_vc()
    cog = Cog()
    vc._handle_track(remote(9, "p1"), 9, "p1")
    vc.on_receive_track = cog.on_track
    vc.on_receive_track = cog.on_track  # a new bound-method object each time
    assert cog.got == ["p1"]
