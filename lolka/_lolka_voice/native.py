"""Нативный вход плеера: библиотека отдаёт дескриптор stdout ffmpeg, а читает и разбирает его ядро (поток `lv-reader`).

Протокол источника (утиная типизация, все три метода необязательны; источник без `_lolka_native_input` идёт Python-путём):

- `_lolka_native_input() -> NativeInput | None` - предложить ядру читать пайп самому. `None` (или исключение) - Python-путь.
  Библиотека отдаёт вход, только если класс не переопределяет `read`, поток ещё не читали из Python и у файла есть `fileno()`.
- `_lolka_native_finished(timeout)` - вызывается в потоке `after` только при естественном конце: дождаться кода выхода
  ffmpeg (не дольше `timeout` секунд) и выставить ошибку (`_current_error`), как это делает `read()` на Python-пути.
- `_lolka_native_detached(raw, partial)` - вызывается у ВЛАДЕЛЬЦА пайпа (`NativeInput.origin`), а не у внешней обёртки: ядро
  перестало читать пайп, но источник остался в работе (его читает Python: `replace_source` на источник-обёртку, которая
  читает через владельца). `raw` - прочитанные ядром байты, которые ещё не разобраны (положить перед
  потоком), `partial` - начало неоконченного Ogg-пакета (для `oggparse.iter_packets(partial=...)`).
"""

from __future__ import annotations

import sys
import threading
from typing import Any, Optional

from . import _core

OGG_OPUS = _core.INPUT_OGG_OPUS
PCM_S16LE = _core.INPUT_PCM_S16LE


def handle_of(fileobj: Any) -> int:
    """Дескриптор файла для ядра: fd на POSIX, HANDLE на Windows."""
    fd = fileobj.fileno()
    if sys.platform == "win32":
        import msvcrt

        return msvcrt.get_osfhandle(fd)
    return fd


class NativeInput:
    """Описание входа для ядра: пайп, формат, источник пайпа и громкость.

    `origin` - объект, которому принадлежит пайп (обычно сам источник ffmpeg): `replace_source` с тем же `origin` оставляет
    читателя на месте и только меняет громкость. `set_gain` можно звать из любого потока, в том числе пока читатель работает.
    """

    def __init__(self, fileobj: Any, kind: int, *, origin: Any, gain: float = 1.0) -> None:
        if kind not in (OGG_OPUS, PCM_S16LE):
            raise ValueError(f"unknown input kind: {kind!r}")
        self.fileobj = fileobj
        self.kind = kind
        self.origin = origin
        self.gain = float(gain)
        self._lock = threading.Lock()
        self._reader: Optional[Any] = None

    def set_gain(self, gain: float) -> None:
        with self._lock:
            self.gain = float(gain)
            reader = self._reader
        if reader is not None:
            reader.set_gain(float(gain))

    def _bind(self, reader: Optional[Any]) -> None:
        with self._lock:
            self._reader = reader
            gain = self.gain
        if reader is not None:
            reader.set_gain(gain)
