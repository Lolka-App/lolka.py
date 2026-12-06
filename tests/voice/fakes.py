"""Фейковая сессия голоса поверх настоящего ядра: Player и FeedPlayer настоящие, send-трек - `_core.FakeSink`."""

from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace

import lolka.voice_client as voice_client_module
from lolka import _lolka_voice as lv
from lolka._lolka_voice import _core
from lolka._lolka_voice.receive import RemoteAudio

FRAME_BYTES = 960 * 2 * 2

#: всё, что тест создал и нужно закрыть после него (conftest)
CREATED: list = []


class FakeSession:
    instances: list = []

    def __init__(self, endpoint, token, *, player=None, receive=False, on_closed=None, on_track_ended=None, on_track=None, request_timeout=15.0):
        self.endpoint = endpoint
        self.token = token
        self.player = player
        self.kwargs = {"receive": receive, "request_timeout": request_timeout}
        self.on_closed = on_closed
        self.on_track = on_track
        self.on_track_ended = on_track_ended
        self.started = False
        self.closed = False
        self.sink = None
        self.receive_requests = 0
        self.receiving = receive
        #: участники, которые уже в канале: выдаются, когда включают приём
        self.participants: list[RemoteAudio] = []
        FakeSession.instances.append(self)

    def attach(self):
        self.sink = _core.FakeSink()
        self.player.attach(self.sink, 111, 0x1234 + len(FakeSession.instances), "0", 4, 1)

    def add_participant(self, user_id, producer_id) -> RemoteAudio:
        audio = remote(user_id, producer_id)
        self.participants.append(audio)
        return audio

    def deliver(self, remote: RemoteAudio) -> None:
        """Как сессия на новый консьюмер: колбэк `on_track` получает источник звука (без вида)."""
        self.on_track(remote, remote.user_id, remote.producer_id)

    def request_receive(self):
        self.receive_requests += 1
        if self.receiving:
            return  # as the real session: receiving, once on, stays on and nothing is handed over again
        self.receiving = True
        for remote in self.participants:
            self.deliver(remote)

    def stats(self):
        data = dict(self.player.stats())
        data.update(receiving=self.receiving, consumers=len(self.participants), transport_state="connected")
        return data

    async def start(self):
        self.started = True
        self.attach()
        if self.receiving:
            for audio in self.participants:
                self.deliver(audio)

    async def close(self):
        self.closed = True
        for remote in self.participants:
            remote._end()
        if self.sink is not None:
            self.player.detach(self.sink)

    def kick(self, reason="kicked"):
        self.on_closed(reason)


class FakeGuild:
    def __init__(self):
        self.states = []
        self.channels = {}

    def get_channel(self, channel_id):
        return self.channels.get(channel_id)

    async def change_voice_state(self, *, channel=None, **kwargs):
        self.states.append(channel)


def make_vc():
    """VoiceClient с уже «подключённой» FakeSession (первая сессия поднята, sink подключён)."""
    FakeSession.instances.clear()
    loop = asyncio.get_running_loop()
    client = SimpleNamespace(_connection=SimpleNamespace(loop=loop, user=None), loop=loop)
    guild = FakeGuild()
    channel = SimpleNamespace(id=1, guild=guild)
    guild.channels[1] = channel
    guild.channels[2] = SimpleNamespace(id=2, guild=guild)
    vc = voice_client_module.VoiceClient(client, channel=channel)
    vc._lv = SimpleNamespace(VoiceSession=FakeSession, Player=lv.Player)
    conn = vc._make_conn("ep1", "t1")
    conn.started = True
    conn.attach()
    vc._conn = conn
    vc._endpoint, vc._token = "ep1", "t1"
    vc._connected = True
    vc._state_ready.set()
    vc.cleanup = lambda: None
    CREATED.append(vc)
    return vc, guild


def remote(user_id, producer_id) -> RemoteAudio:
    """Входящий звук участника, который сессия выдаёт сама (в `participants` не попадает)."""
    return RemoteAudio(user_id, producer_id, f"c-{producer_id}", 1)


def vsu(channel_id):
    # discord.py отдаёт сырой payload шлюза: channel_id - строка со snowflake
    return {"session_id": "s", "channel_id": None if channel_id is None else str(channel_id)}


def vserveru(token, endpoint):
    return {"token": token, "endpoint": endpoint, "guild_id": "1"}


async def wait_for(predicate, timeout=3.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, "timed out"
        await asyncio.sleep(0.01)


def packets(vc) -> list:
    """Разобранные RTP-пакеты, ушедшие в sink текущей сессии клиента."""
    return [_core.parse_rtp(b) for b in vc._conn.sink.take()]
