"""e2e голоса lolka.py против настоящего mediasoup-SFU (Node или Rust). Не входит в обычный pytest.

Проходит через публичный API: VoiceClient (play, pause, source, on_receive_track, AudioBroadcast, переезд на новый
токен) с настоящей сессией и нативным ядром; не настоящие только шлюз и гильдия (заглушки).

Запуск против уже поднятого SFU (его BACKEND_URL указывает на --backend-port):
    python tests/voice/e2e_sfu.py --sfu ws://127.0.0.1:18190 --backend-port 9999
Контейнеры Node и Rust: tools/e2e-docker.sh node|rust.

LOLKA_E2E_IDLE_SECONDS (по умолчанию 20, для полной проверки 300) - сколько бот простаивает без RTP.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
import threading
import time
from types import SimpleNamespace

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "e2e"))

import lolka  # noqa: E402
from lolka import _lolka_voice as lv  # noqa: E402
from lolka._lolka_voice import _core  # noqa: E402
from sources import LoopedOpus, ToneSource  # noqa: E402
from lolka.voice_client import VoiceClient  # noqa: E402

FAILURES = []


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def check(ok, what):
    log("ok  " if ok else "FAIL", what)
    if not ok:
        FAILURES.append(what)


class Guild:
    async def change_voice_state(self, *, channel=None, **kwargs):
        pass

    def get_channel(self, channel_id):
        return None


async def connect(url, token):
    """VoiceClient с настоящей сессией: так connect() собирает его после VOICE_SERVER_UPDATE."""
    loop = asyncio.get_running_loop()
    guild = Guild()
    client = SimpleNamespace(_connection=SimpleNamespace(loop=loop, user=None), loop=loop)
    vc = VoiceClient(client, channel=SimpleNamespace(id=1, guild=guild))
    vc.cleanup = lambda: None
    vc._leave_wait = 0.05
    vc._endpoint, vc._token = url, token
    conn = vc._make_conn(url, token)
    vc._conn = conn
    await conn.start()
    vc._connected = True
    vc._state_ready.set()
    return vc


class Listener:
    """Слушатель: VoiceClient с on_receive_track, PCM по участникам через recv()."""

    def __init__(self):
        self.pcm = {}
        self.vc = None
        self.tasks = []

    async def start(self, url, token):
        self.vc = await connect(url, token)
        self.vc.on_receive_track = self._on_track
        await asyncio.sleep(0.5)
        return self

    def _on_track(self, track, user_id, producer_id):
        self.pcm.setdefault(user_id, [])
        self.tasks.append(asyncio.ensure_future(self._read(track, user_id)))

    async def _read(self, track, user_id):
        try:
            while True:
                frame = await track.recv()
                self.pcm[user_id].append(frame.to_ndarray().reshape(-1, 2))
        except lolka.MediaStreamError:
            pass

    def seconds(self, user):
        return sum(len(c) for c in self.pcm.get(user, ())) / 48000

    def channels(self, user):
        data = np.concatenate(self.pcm[user]) / 32768.0 if self.pcm.get(user) else np.zeros((1, 2))
        return float(np.sqrt((data[:, 0] ** 2).mean())), float(np.sqrt((data[:, 1] ** 2).mean()))


def start_backend(port):
    from fake_backend import Handler, Server

    server = Server(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


async def wait_for_sfu(url):
    import aiohttp

    async with aiohttp.ClientSession() as s:
        for _ in range(100):
            try:
                ws = await s.ws_connect(f"{url}?token=u1")
                await ws.close()
                return
            except Exception:
                await asyncio.sleep(0.2)
    raise RuntimeError(f"SFU {url} did not come up")


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sfu", required=True)
    ap.add_argument("--backend-port", type=int, default=9999)
    args = ap.parse_args()
    idle = float(os.environ.get("LOLKA_E2E_IDLE_SECONDS", "20"))
    url = args.sfu
    backend = start_backend(args.backend_port)
    clients = []
    try:
        await wait_for_sfu(url)
        log("SFU", url, "core", lv.build_info())

        bot = await connect(url, "u1")
        clients.append(bot)
        check(bot.stats()["transport_state"] == "connected", "bot ready, send transport connected")
        check(not bot.stats()["receiving"] and _core.stats()["peers"] == 1, "no recv transport until on_receive_track is assigned")

        listener = await Listener().start(url, "u2")
        clients.append(listener.vc)
        check(listener.vc.stats()["receiving"] and any(str(t[1]) == "1" for t in listener.vc._remote_tracks.values()), "listener consumes the bot")

        bot.play(LoopedOpus(seconds=30))
        await asyncio.sleep(3)
        got = listener.seconds(1)
        check(got >= 2.4, f"listener read {got:.2f} s of frames in 3 s")
        stats = bot.stats()
        check(stats["drops"] == 0 and stats["bursts"] == 0, f"no drops/bursts on the sender ({stats})")

        bot.pause()
        await asyncio.sleep(0.4)
        at_pause = listener.seconds(1)
        await asyncio.sleep(2)
        check(bot.is_paused() and listener.seconds(1) == at_pause, f"no audio while paused ({at_pause:.2f} -> {listener.seconds(1):.2f})")
        bot.resume()
        await asyncio.sleep(1.2)
        check(listener.seconds(1) - at_pause >= 0.8, f"audio flows after resume (+{listener.seconds(1) - at_pause:.2f} s)")
        bot.stop()
        check(not bot.is_playing(), "stop() ends the playback")

        # PCM через нативный кодер: тон только слева остаётся только слева
        listener.pcm[1] = []
        done = []
        bot.play(ToneSource(seconds=10), after=done.append, bitrate=128, signal_type="music")
        await asyncio.sleep(3)
        left, right = listener.channels(1)
        check(left > 0.05 and right < 0.01, f"stereo PCM through the native encoder: L={left:.3f} R={right:.3f}")
        bot.stop()

        # трансляция: один источник, две комнаты, слушатель получает два трека
        bot2 = await connect(url, "u4")
        clients.append(bot2)
        await asyncio.sleep(0.5)
        radio = lolka.AudioBroadcast()
        bot.play(radio)
        bot2.play(radio)
        listener.pcm[1], listener.pcm[4] = [], []
        radio.play(ToneSource(seconds=12, left_only=False))
        await asyncio.sleep(3.5)
        a, b = listener.seconds(1), listener.seconds(4)
        check(a >= 2.5 and b >= 2.5, f"broadcast reaches both rooms ({a:.2f} s / {b:.2f} s)")
        check(radio.stats()["status"] == "playing" and radio.stats()["subscribers"] == 2, f"broadcast stats {radio.stats()}")
        bot2.stop()
        mark = listener.seconds(1)
        await asyncio.sleep(1.5)
        check(listener.seconds(1) - mark >= 1.0, "the other room keeps playing after one leaves")
        radio.stop()
        bot.stop()

        # переезд на новый токен: сессия пересоздаётся, источник доигрывает
        bot.play(LoopedOpus(seconds=30))
        await asyncio.sleep(1)
        old = bot._conn
        bot._room_changed = True  # what on_voice_state_update sets when the bot is moved to another channel
        await bot.on_voice_server_update({"token": "u7", "endpoint": url, "guild_id": "1"})
        for _ in range(100):
            if bot._conn is not old and bot._conn._started:
                break
            await asyncio.sleep(0.1)
        await asyncio.sleep(3)
        check(bot._conn is not old and bot.is_playing(), "the client migrated to the new session and keeps playing")
        check(listener.seconds(7) >= 2.0, f"listener hears the bot after the migration as user 7 ({listener.seconds(7):.2f} s)")
        bot.stop()

        if idle:
            log(f"idle {idle:.0f} s")
            await asyncio.sleep(idle)
            check(bot.stats()["transport_state"] == "connected" and listener.vc._conn._recv.transport.state == "connected", f"transports alive after {idle:.0f} s idle")
            listener.pcm[7] = []
            bot.play(LoopedOpus(seconds=10))
            await asyncio.sleep(2)
            check(listener.seconds(7) >= 1.5, "audio flows after idle")
            bot.stop()
    finally:
        for vc in clients:
            try:
                await vc.disconnect()
            except Exception:
                pass
        lv.shutdown(3000)
        backend.shutdown()
    log("FAILED:" if FAILURES else "all checks passed", *FAILURES)
    return 1 if FAILURES else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
