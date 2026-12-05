"""Поток событий ядра: забирает пачки из `_core.poll_events()` без GIL и раздаёт их подписчикам.

Нативные потоки Python не трогают: всё, что ядро хочет сообщить, приходит сюда очередью.
Подписка идёт по виду события и ключу (id пира, отправителя или Feed) и держит обработчик слабо.
Обработчик с `loop` вызывается через `loop.call_soon_threadsafe` (одна пачка на loop за раз),
без `loop` - прямо в потоке событий (для коротких потокобезопасных обработчиков).
В простое поток не просыпается ни разу: `poll_events(-1)` ждёт без срока.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import weakref
from typing import Any, Callable, Dict, List, Optional, Tuple

from . import _core

_log = logging.getLogger("lolka.voice")
_native_log = logging.getLogger("lolka.voice.native")

# rtc::LogLevel: None=0, Fatal=1, Error=2, Warning=3, Info=4, Debug=5, Verbose=6
_LOG_LEVELS = {1: logging.CRITICAL, 2: logging.ERROR, 3: logging.WARNING, 4: logging.INFO, 5: logging.DEBUG, 6: logging.DEBUG}

# ключ события: индекс поля, по которому оно маршрутизируется
_KEY_INDEX = {"state": 1, "track_open": 1, "audio": 1, "sender_end": 1, "feed_end": 1, "feed_playable": 1}


def _ref(handler: Callable):
    if hasattr(handler, "__self__") and hasattr(handler, "__func__"):
        return weakref.WeakMethod(handler)
    return lambda: handler


class EventPump:
    def __init__(self):
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._handlers: Dict[Tuple[str, Any], List[Tuple[Optional[asyncio.AbstractEventLoop], Callable]]] = {}
        self.wakeups = 0

    def subscribe(self, kind: str, key: Any, loop: Optional[asyncio.AbstractEventLoop], handler: Callable) -> Callable[[], None]:
        """Подписаться на события `kind` с ключом `key`. Возвращает функцию отписки."""
        entry = (loop, _ref(handler))
        with self._lock:
            self._handlers.setdefault((kind, key), []).append(entry)
        self.ensure_started()

        def unsubscribe():
            with self._lock:
                items = self._handlers.get((kind, key))
                if items is None:
                    return
                try:
                    items.remove(entry)
                except ValueError:
                    return
                if not items:
                    del self._handlers[(kind, key)]

        return unsubscribe

    def ensure_started(self):
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._thread = threading.Thread(target=self._run, name="lolka-voice-events", daemon=True)
            self._thread.start()

    def join(self, timeout: float = 2.0) -> None:
        """Дождаться выхода потока событий (он выходит по событию shutdown): при финализации интерпретатора
        поток, возвращающийся из нативного ожидания, иначе остаётся без GIL и убивается принудительно."""
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout)

    def _targets(self, ev: tuple):
        index = _KEY_INDEX.get(ev[0])
        if index is None:
            return ()
        with self._lock:
            items = list(self._handlers.get((ev[0], ev[index]), ()))
        out = []
        dead = []
        for entry in items:
            handler = entry[1]()
            if handler is None:
                dead.append(entry)
            else:
                out.append((entry[0], handler))
        if dead:
            with self._lock:
                bucket = self._handlers.get((ev[0], ev[index]))
                if bucket is not None:
                    for entry in dead:
                        if entry in bucket:
                            bucket.remove(entry)
                    if not bucket:
                        del self._handlers[(ev[0], ev[index])]
        return out

    def _run(self):
        while True:
            events = _core.poll_events(-1)
            if events is None:
                return  # ядро остановлено, событий не будет: поток выходит (init() запустит его снова)
            self.wakeups += 1
            by_loop: Dict[Any, List[Tuple[Callable, tuple]]] = {}
            stop = False
            for ev in events:
                kind = ev[0]
                if kind == "shutdown":
                    stop = True
                    continue
                if kind == "log":
                    _native_log.log(_LOG_LEVELS.get(ev[1], logging.WARNING), "%s", ev[2])
                    continue
                for loop, handler in self._targets(ev):
                    if loop is None:
                        try:
                            handler(ev)
                        except Exception:
                            _log.exception("voice: event handler failed")
                    else:
                        by_loop.setdefault(loop, []).append((handler, ev))
            for loop, batch in by_loop.items():
                try:
                    loop.call_soon_threadsafe(_deliver, batch)
                except RuntimeError:  # loop закрыт
                    pass
            if stop:
                return


def _deliver(batch: List[Tuple[Callable, tuple]]):
    for handler, ev in batch:
        try:
            handler(ev)
        except Exception:
            _log.exception("voice: event handler failed")


pump = EventPump()
