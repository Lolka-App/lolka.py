import os
import subprocess
import sys

import lolka.player as player_module


def _spawn():
    audio = player_module.FFmpegAudio.__new__(player_module.FFmpegAudio)
    process = audio._spawn_process([sys.executable, "-c", "pass"], stdout=subprocess.DEVNULL)
    process.wait()
    return process


def test_ffmpeg_priority_lowered(monkeypatch):
    calls = []
    monkeypatch.setattr(os, "setpriority", lambda which, pid, value: calls.append((which, pid, value)), raising=False)
    monkeypatch.setattr(os, "PRIO_PROCESS", 0, raising=False)
    process = _spawn()
    assert calls == [(0, process.pid, player_module.FFMPEG_NICE)]
    assert player_module.FFMPEG_NICE == 10


def test_ffmpeg_priority_errors_ignored(monkeypatch):
    def boom(*args):
        raise PermissionError("denied")

    monkeypatch.setattr(os, "setpriority", boom, raising=False)
    monkeypatch.setattr(os, "PRIO_PROCESS", 0, raising=False)
    assert _spawn().returncode == 0


def test_ffmpeg_priority_missing_on_windows(monkeypatch):
    monkeypatch.delattr(os, "setpriority", raising=False)
    assert _spawn().returncode == 0
