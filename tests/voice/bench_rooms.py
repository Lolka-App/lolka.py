"""Замер: N комнат (VoiceClient lolka.py, Opus без перекодирования) x 50 pkt/с в одном процессе против SFU.

CPU процесса и пейсера, tick_work_us, число потоков, лаг пустого asyncio-loop в том же процессе.
    python tests/voice/bench_rooms.py --sfu ws://127.0.0.1:8190 -n 100 --seconds 60
Запускается внутри контейнера в сетевом пространстве SFU: tools/bench-docker.sh.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
import time
from types import SimpleNamespace

import psutil

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "e2e"))

from lolka import _lolka_voice as lv  # noqa: E402
from lolka._lolka_voice import _core  # noqa: E402
from lolka.voice_client import VoiceClient  # noqa: E402
from sources import LoopedOpus  # noqa: E402


class Guild:
    async def change_voice_state(self, *, channel=None, **kwargs):
        pass


async def loop_lag(samples, stop):
    while not stop.is_set():
        t = time.perf_counter()
        await asyncio.sleep(0.010)
        samples.append((time.perf_counter() - t - 0.010) * 1000)


async def connect(url, token):
    loop = asyncio.get_running_loop()
    client = SimpleNamespace(_connection=SimpleNamespace(loop=loop, user=None), loop=loop)
    vc = VoiceClient(client, channel=SimpleNamespace(id=1, guild=Guild()))
    vc.cleanup = lambda: None
    vc._leave_wait = 0.0
    vc._endpoint, vc._token = url, token
    conn = vc._make_conn(url, token)
    vc._conn = conn
    await conn.start()
    vc._connected = True
    vc._state_ready.set()
    return vc


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sfu", default="ws://127.0.0.1:8190")
    ap.add_argument("-n", type=int, default=100)
    ap.add_argument("--seconds", type=float, default=60)
    args = ap.parse_args()
    proc = psutil.Process()
    t0 = time.monotonic()
    sem = asyncio.Semaphore(20)

    async def up(i):
        async with sem:
            return await connect(args.sfu, f"u{i + 1}")

    clients = await asyncio.gather(*[up(i) for i in range(args.n)])
    print(f"{args.n} clients up in {time.monotonic() - t0:.1f}s; threads={proc.num_threads()} (before play)", flush=True)
    for vc in clients:
        vc.play(LoopedOpus(seconds=args.seconds + 30))
    await asyncio.sleep(5)  # прогрев
    lags, stop = [], asyncio.Event()
    lag_task = asyncio.ensure_future(loop_lag(lags, stop))
    _core.reset_stats()
    cpu0, w0 = proc.cpu_times(), time.monotonic()
    pacer0 = _core.stats()["pacer"]["cpu_s"]
    th0 = {t.id: t.user_time + t.system_time for t in proc.threads()}
    sent0 = sum(vc.stats()["packets_sent"] for vc in clients)
    await asyncio.sleep(args.seconds)
    cpu1, w1 = proc.cpu_times(), time.monotonic()
    st = _core.stats()
    th1 = {t.id: t.user_time + t.system_time for t in proc.threads()}
    sent1 = sum(vc.stats()["packets_sent"] for vc in clients)
    stop.set()
    await lag_task
    wall = w1 - w0
    cpu = ((cpu1.user + cpu1.system) - (cpu0.user + cpu0.system)) / wall
    lags.sort()
    agg = {}
    for vc in clients:
        for k, v in vc.stats().items():
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                agg[k] = agg.get(k, 0) + v
    top = sorted(((th1[t] - th0.get(t, 0)) / wall for t in th1), reverse=True)[:6]
    pc = st["pacer"]
    print(f"window {wall:.1f}s  process CPU {cpu * 100:.1f}% of one core")
    print(f"pacer thread CPU {(pc['cpu_s'] - pacer0) / wall * 100:.1f}%  tick_work_us {pc['tick_work_us']}  late p99 {pc['late_p99_ms']:.2f} ms max {pc['late_max_ms']:.2f} ms  late_ticks {pc['late_ticks']}/{pc['ticks']}")
    print(f"threads total {proc.num_threads()}; top-6 thread CPU% {[round(x * 100, 1) for x in top]}")
    print(f"packets/s {(sent1 - sent0) / wall:.0f} (expected {args.n * 50})  sender totals {agg}")
    print(f"asyncio idle-loop lag: p50 {lags[len(lags) // 2]:.2f} p99 {lags[int(len(lags) * .99)]:.2f} max {lags[-1]:.2f} ms ({len(lags)} samples)")
    t1 = time.monotonic()
    for vc in clients:
        await vc.disconnect()
    lv.shutdown(3000)
    print(f"closed all in {time.monotonic() - t1:.2f}s, threads after shutdown {proc.num_threads()}")


if __name__ == "__main__":
    asyncio.run(main())
