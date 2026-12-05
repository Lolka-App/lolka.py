"""Жизненный цикл ядра: ленивый init при первом голосовом клиенте и shutdown при выходе."""

from __future__ import annotations

import atexit
import logging
import threading
from typing import Optional

from . import _core

_init_lock = threading.Lock()
_atexit_registered = False

_NATIVE_LEVELS = ((logging.DEBUG, 5), (logging.INFO, 4), (logging.WARNING, 3), (logging.ERROR, 2))


def _native_log_level() -> int:
    effective = logging.getLogger("lolka.voice.native").getEffectiveLevel()
    for py_level, native in _NATIVE_LEVELS:
        if effective <= py_level:
            return native
    return 1


def shutdown(timeout_ms: int = 3000) -> None:
    """Остановить ядро: закрыть пиры и отправителей, остановить пейсер и поток событий. После этого возможен `init()`."""
    from .events import pump

    _core.shutdown(timeout_ms)
    pump.join(2.0)


def init(log_level: Optional[int] = None) -> None:
    """Поднять ядро (идемпотентно): пейсер, поток событий, мост логов libdatachannel.

    Вызывается лениво, при первом голосовом клиенте: у бота без голоса нет лишних потоков. Уровень нативных
    логов берётся из логгера `lolka.voice.native`, по умолчанию WARNING. После `shutdown()` возможен повторный `init()`.
    Fork после старта голоса не поддерживается, как у любой многопоточной библиотеки.
    """
    global _atexit_registered
    with _init_lock:
        _core.init(_native_log_level() if log_level is None else log_level)
        from .events import pump

        pump.ensure_started()
        if not _atexit_registered:
            _atexit_registered = True
            # аналог ndc.cleanup(): без этого процесс бота с живыми пирами не завершится сам
            atexit.register(shutdown, 3000)
