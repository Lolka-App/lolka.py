"""Источники звука для e2e и замера: Opus из файла по кругу и PCM-тон."""

from __future__ import annotations

import math
import os
import struct
import threading

from lolka._lolka_voice.ogg import opus_packets
from lolka.player import AudioSource

FIXTURE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tone-left-2s.opus")


class LoopedOpus(AudioSource):
    """Opus-источник: файл по кругу заданное число секунд."""

    def __init__(self, seconds=20):
        with open(FIXTURE, "rb") as f:
            self.packets = list(opus_packets(f))
        self.limit = int(seconds * 50)
        self.n = 0
        self.cleaned = threading.Event()

    def is_opus(self):
        return True

    def read(self):
        if self.n >= self.limit:
            return b""
        self.n += 1
        return self.packets[self.n % len(self.packets)]

    def cleanup(self):
        self.cleaned.set()


class ToneSource(AudioSource):
    """PCM-источник: тон 440 Гц, по умолчанию только левый канал."""

    def __init__(self, seconds=20, left_only=True):
        self.frames = int(seconds * 50)
        self.n = 0
        self.left_only = left_only

    def is_opus(self):
        return False

    def read(self):
        if self.n >= self.frames:
            return b""
        out = bytearray()
        base = self.n * 960
        for i in range(960):
            v = int(9000 * math.sin(2 * math.pi * 440 * (base + i) / 48000))
            out += struct.pack("<hh", v, 0 if self.left_only else v)
        self.n += 1
        return bytes(out)
