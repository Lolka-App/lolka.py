"""Минимальный разбор Ogg/Opus: отдаёт Opus-пакеты (без OpusHead/OpusTags)."""

from __future__ import annotations

from typing import BinaryIO, Iterator


def opus_packets(f: BinaryIO) -> Iterator[bytes]:
    partial = b""
    index = 0
    while True:
        head = f.read(27)
        if len(head) < 27 or head[:4] != b"OggS":
            return
        nseg = head[26]
        table = f.read(nseg)
        for lace in table:
            partial += f.read(lace)
            if lace < 255:
                if index >= 2:
                    yield partial
                index += 1
                partial = b""
