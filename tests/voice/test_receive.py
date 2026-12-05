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

import pytest

import lolka
from lolka._lolka_voice.errors import MediaStreamError

from .fakes import FRAME_BYTES, make_vc, remote, wait_for

pytestmark = pytest.mark.asyncio


def pcm(frames, value=1):
    return (value.to_bytes(2, "little", signed=True)) * (FRAME_BYTES // 2) * frames


async def test_every_delivery_gets_its_own_view_of_the_track():
    vc, _ = make_vc()
    source = remote(7, "p1")
    got = []
    vc.on_receive_track = lambda track, uid, pid: got.append((track, uid, pid))
    vc._conn.on_track(source.track(), source.user_id, source.producer_id)
    vc.on_receive_track = lambda track, uid, pid: got.append((track, uid, pid))
    first, second = got[0][0], got[1][0]
    assert first is not second
    assert [(uid, pid) for _, uid, pid in got] == [(7, "p1"), (7, "p1")]
    source._push(0, pcm(2))
    await asyncio.sleep(0.05)
    frame_a = await asyncio.wait_for(first.recv(), 1)
    frame_b = await asyncio.wait_for(second.recv(), 1)
    assert frame_a.samples == frame_b.samples == 960
    first.stop()
    assert first.readyState == "ended" and second.readyState == "live"
    source._push(1920, pcm(1))
    assert [(await asyncio.wait_for(second.recv(), 1)).pts for _ in range(2)] == [960, 1920]


async def test_recv_returns_an_av_frame_and_the_end_raises_media_stream_error():
    vc, _ = make_vc()
    source = remote(1, "p1")
    got = []
    vc.on_receive_track = lambda track, uid, pid: got.append(track)
    vc._conn.on_track(source.track(), 1, "p1")
    track = got[0]
    assert track.kind == "audio" and track.id == "p1" and track.readyState == "live"
    source._push(1920, pcm(1, 1000))
    frame = await asyncio.wait_for(track.recv(), 1)
    assert (frame.format.name, frame.layout.name, frame.sample_rate, frame.samples, frame.pts) == ("s16", "stereo", 48000, 960, 1920)
    assert frame.time_base.denominator == 48000
    ended = []
    track.on("ended", lambda: ended.append(1))
    source._end()
    with pytest.raises(MediaStreamError):
        await asyncio.wait_for(track.recv(), 1)
    assert ended == [1] and track.readyState == "ended"
    assert MediaStreamError is lolka.MediaStreamError


async def test_coroutine_callback_is_awaited_and_user_id_is_an_int():
    vc, _ = make_vc()
    seen = []

    async def callback(track, uid, pid):
        seen.append((uid, pid))

    vc.on_receive_track = callback
    source = remote("42", "p1")
    vc._conn.on_track(source.track(), source.user_id, source.producer_id)
    await wait_for(lambda: seen == [(42, "p1")])


async def test_ended_producer_is_forgotten_and_a_new_track_is_delivered_again():
    vc, _ = make_vc()
    got = []
    vc.on_receive_track = lambda track, uid, pid: got.append(track)
    first = remote(1, "p1")
    vc._conn.on_track(first.track(), 1, "p1")
    first._end()
    assert "p1" not in vc._remote_tracks and got[0].readyState == "ended"
    second = remote(1, "p1")
    vc._conn.on_track(second.track(), 1, "p1")
    assert len(got) == 2 and got[1].readyState == "live"


async def test_receiving_without_pyav_is_refused_with_a_hint(monkeypatch):
    import importlib.util

    vc, _ = make_vc()
    real = importlib.util.find_spec
    monkeypatch.setattr(importlib.util, "find_spec", lambda name, *a: None if name == "av" else real(name, *a))
    with pytest.raises(RuntimeError, match=r"lolka.py\[voice\]"):
        vc.on_receive_track = lambda *a: None
    assert vc.on_receive_track is None
    vc.on_receive_track = None
