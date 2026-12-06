"""
На платформе без нативного бинаря `import lolka` и всё, кроме голоса, работает, а голос даёт понятную ошибку
со списком платформ. Платформа подменяется в подпроцессе (архитектура, которой нет во вложенном ядре).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys

MANIFEST = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", *"lolka/_lolka_voice".split("/"), "MANIFEST.json")

SCRIPT = r"""
import asyncio, json, platform
platform.machine = lambda: "sparc64"
import lolka

from types import SimpleNamespace

out = {"broadcast": lolka.AudioBroadcast.__name__}


async def main():
    loop = asyncio.get_running_loop()
    client = SimpleNamespace(_connection=SimpleNamespace(loop=loop, user=None), loop=loop)
    channel = SimpleNamespace(id=1, guild=SimpleNamespace(id=5, channels={}))
    for name, attempt in (
        ("client", lambda: lolka.VoiceClient(client, channel=channel)),
        ("media_error", lambda: lolka.MediaStreamError),
    ):
        try:
            attempt()
            out[name] = "no error"
        except BaseException as error:
            out[name] = [type(error).__name__, str(error)]


asyncio.run(main())
print(json.dumps(out))
"""


def test_import_and_non_voice_api_work_while_voice_says_which_platform_is_missing():
    run = subprocess.run([sys.executable, "-c", SCRIPT], capture_output=True, text=True, timeout=60)
    assert run.returncode == 0, run.stderr
    out = json.loads(run.stdout.strip().splitlines()[-1])
    with open(MANIFEST) as f:
        platforms = json.load(f)["platforms"]
    assert out["broadcast"] == "AudioBroadcast"
    for name, error in (("client", "RuntimeError"), ("media_error", "AttributeError")):
        assert out[name][0] == error, name
        assert "no native voice core for " in out[name][1] and "sparc64" in out[name][1], name
        assert "available platforms: " in out[name][1], name
        for key in platforms:
            assert key in out[name][1], name
