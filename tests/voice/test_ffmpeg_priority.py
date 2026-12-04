import os
import subprocess
import sys

import lolka.player as player_module


def _spawn():
    audio = player_module.FFmpegAudio.__new__(player_module.FFmpegAudio)
    process = audio._spawn_process([sys.executable, "-c", "pass"], stdout=subprocess.DEVNULL)
    process.wait()
    return process


def _no_proc(path):
    raise FileNotFoundError(path)


def _patch(monkeypatch, setpriority, listdir=_no_proc, base=0):
    monkeypatch.setattr(os, "setpriority", setpriority, raising=False)
    monkeypatch.setattr(os, "getpriority", lambda which, pid: base, raising=False)
    monkeypatch.setattr(os, "PRIO_PROCESS", 0, raising=False)
    monkeypatch.setattr(os, "listdir", listdir)


def test_ffmpeg_priority_lowered(monkeypatch):
    calls = []
    _patch(monkeypatch, lambda which, pid, value: calls.append((which, pid, value)))
    process = _spawn()
    assert calls == [(0, process.pid, 10)]


def test_ffmpeg_priority_relative_and_capped(monkeypatch):
    calls = []
    _patch(monkeypatch, lambda which, pid, value: calls.append(value), base=15)
    _spawn()
    assert calls == [19]


def test_ffmpeg_priority_threads(monkeypatch):
    calls = []
    _patch(monkeypatch, lambda which, pid, value: calls.append(pid), listdir=lambda path: ["111", "112"])
    process = _spawn()
    assert calls == [process.pid, 111, 112]


def test_ffmpeg_priority_thread_error_ignored(monkeypatch):
    calls = []

    def setpriority(which, pid, value):
        calls.append(pid)
        if pid == 111:
            raise ProcessLookupError()

    _patch(monkeypatch, setpriority, listdir=lambda path: ["111", "112"])
    process = _spawn()
    assert calls == [process.pid, 111, 112]


def test_ffmpeg_priority_errors_ignored(monkeypatch):
    def boom(*args):
        raise PermissionError("denied")

    _patch(monkeypatch, boom)
    assert _spawn().returncode == 0


def test_ffmpeg_priority_missing_on_windows(monkeypatch):
    monkeypatch.delattr(os, "setpriority", raising=False)
    assert _spawn().returncode == 0
