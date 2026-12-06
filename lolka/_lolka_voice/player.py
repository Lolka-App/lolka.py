"""Воспроизведение: `Player` (отправитель комнаты) и `FeedPlayer` (один источник на много комнат).

`AudioSource.read()` и `cleanup()` блокирующие (ffmpeg-пайп, сеть), поэтому источник читается в отдельном
потоке-читателе, который кладёт данные в нативную очередь (`push_opus`/`push_pcm`, при полной очереди
блокируется в нативе без GIL). Пейсинг, RTP и кодирование PCM - в нативе; Python на пакет не выполняется.

`AudioSource` берётся по утиной типизации: `read() -> bytes`, `is_opus() -> bool`, `cleanup()`.
`after` вызывается в отдельном потоке уже после `source.cleanup()`; все методы потокобезопасны и могут
вызываться из любого потока, в том числе из `after`.
"""

from __future__ import annotations

import itertools
import logging
import threading
from typing import Any, Callable, Dict, Optional

from . import _core
from .errors import MediaStreamError
from .events import pump
from .lifecycle import init
from .native import OGG_OPUS

_log = logging.getLogger("lolka.voice")

SAMPLES_PER_FRAME = 960
# Сколько ждать завершения потока-читателя перед вызовом after
AFTER_JOIN_TIMEOUT = 2.0

AfterCallback = Callable[[Optional[Exception]], Any]

_tokens = itertools.count(1)
_generations = itertools.count(2)


def dispatch_after(pb: "_Playback", error: Optional[Exception], natural: bool = False, call_after: bool = True) -> None:
    """Вызвать `after` источника в отдельном потоке, когда его читатель вышел (cleanup уже сделан).

    `natural` - источник доиграл сам (пейсер дошёл до маркера конца): нативный читатель тогда ещё ждёт код выхода ffmpeg.
    `call_after=False` - только довести источник до освобождения (закрытие плеера).
    """
    after = pb.after if call_after else None
    if after is None and not pb.settles:
        return

    def run() -> None:
        # after видит уже освобождённый источник (cleanup идёт в потоке-читателе или в settle)
        err = pb.settle(natural, error)
        if after is None:
            return
        try:
            after(err)
        except Exception:
            _log.exception("error in the after callback")

    threading.Thread(target=run, name="lolka-voice-after", daemon=True).start()


def dispatch_leave(after: Optional[AfterCallback]) -> None:
    """Вызвать `after` подписки (канал покинул трансляцию) в отдельном потоке: читателя ждать нечего."""
    if after is None:
        return

    def run() -> None:
        try:
            after(None)
        except Exception:
            _log.exception("error in the after callback")

    threading.Thread(target=run, name="lolka-voice-after", daemon=True).start()


class _Playback:
    """Один проигрываемый источник. Общая часть: Python-читатель (`_PyPlayback`) и нативный читатель (`_NativePlayback`)."""

    settles = False  # нужен ли settle() даже без after (нативный читатель освобождает источник в нём)
    reader: Any = None

    def settle(self, natural: bool, error: Optional[Exception]) -> Optional[Exception]:
        """Поток `after`: дождаться выхода читателя и освобождения источника, вернуть ошибку для `after`."""
        raise NotImplementedError

    def stop(self, cleanup: bool = True) -> None:
        raise NotImplementedError


class _PyPlayback(_Playback):
    """Источник, который читает поток Python."""

    def __init__(self, target: Any, gen: int, source: Any, after: Optional[AfterCallback], wait_for: Optional["_Playback"] = None) -> None:
        self.target = target
        self.gen = gen
        self.source = source
        self.after = after
        self.token = next(_tokens)
        self.passthrough = bool(source.is_opus())
        self.error: Optional[Exception] = None
        self.exited = threading.Event()
        self._stop = threading.Event()
        self._cleanup = True
        self._cleaned = False
        self._wait_for = wait_for
        self._thread = threading.Thread(target=self._run, name="lolka-voice-reader", daemon=True)
        self._thread.start()

    def stop(self, cleanup: bool = True) -> None:
        """Попросить поток-читатель выйти; `cleanup` - вызвать `source.cleanup()`."""
        self._cleanup = cleanup
        self._stop.set()
        self.target.wake_writers()

    def settle(self, natural: bool, error: Optional[Exception]) -> Optional[Exception]:
        self.exited.wait(AFTER_JOIN_TIMEOUT)
        return error

    def _do_cleanup(self) -> None:
        if self._cleaned:
            return
        self._cleaned = True
        try:
            self.source.cleanup()
        except Exception:
            _log.exception("error while cleaning up the audio source")

    def _wait_prev(self) -> bool:
        """Дождаться выхода предыдущего читателя; `False` - нас остановили."""
        prev, self._wait_for = self._wait_for, None
        if prev is None:
            return True
        # предыдущий читатель мог читать тот же канал (источник-обёртка): два потока на один пайп недопустимы
        while not prev.exited.wait(0.05):
            if self._stop.is_set():
                # cleanup не должен идти параллельно с read() старого потока. Замещённый читатель (cleanup=False)
                # ждёт без таймаута: иначе в цепочке A->B->C при зависшем read() у A читатель C начнёт читать параллельно с A.
                prev.exited.wait(AFTER_JOIN_TIMEOUT if self._cleanup else None)
                return False
        return not self._stop.is_set()

    def _run(self) -> None:
        target, gen = self.target, self.gen
        try:
            if not self._wait_prev():
                return
            while not self._stop.is_set():
                try:
                    data = self.source.read()
                    if data:
                        ok = target.push_opus(bytes(data), gen) if self.passthrough else target.push_pcm(bytes(data), gen)
                        if not ok:
                            return
                        continue
                    if not self.passthrough:
                        # остаток PCM меньше кадра дополняется нулями
                        target.flush_encoder(gen)
                except Exception as exc:
                    self.error = exc
                else:
                    # источник мог закончиться из-за ошибки (умер ffmpeg): её видит after, как у AudioPlayer
                    error = getattr(self.source, "_current_error", None)
                    self.error = error if isinstance(error, Exception) else None
                if self._stop.is_set():
                    return
                # cleanup строго до after: обе стороны (after и cleanup) видят источник уже освобождённым
                self._do_cleanup()
                target.end(gen, self.token)
                return
        except Exception as exc:
            _log.exception("voice: reader thread failed")
            self.error = exc
            self._do_cleanup()
            try:
                target.end(gen, self.token)
            except Exception:
                pass
        finally:
            if self._cleanup and not self._cleaned:
                self._do_cleanup()
            self.exited.set()


class _NativePlayback(_Playback):
    """Источник, пайп которого читает ядро. Python-потока-читателя нет: конец приходит событием `sender_end`/`feed_end`,
    освобождение источника и код выхода ffmpeg - в `settle` (поток `after`)."""

    settles = True

    def __init__(self, target: Any, gen: int, source: Any, after: Optional[AfterCallback], ninput: Any,
                 reader: Any = None, token: Optional[int] = None) -> None:
        if bool(source.is_opus()) != (ninput.kind == OGG_OPUS):
            raise ValueError("the native input does not match is_opus()")
        self.target = target
        self.gen = gen
        self.source = source
        self.after = after
        self.ninput = ninput
        self.origin = ninput.origin
        self.passthrough = ninput.kind == OGG_OPUS
        self.token = token if token is not None else next(_tokens)
        self.error: Optional[Exception] = None
        self.exited = threading.Event()
        self._cleanup = True
        self._cleaned = False
        self._settle_lock = threading.Lock()
        self._settled = False
        self._result: Optional[Exception] = None
        if reader is None:
            from .native import handle_of

            reader = _core.Reader(target, handle_of(ninput.fileobj), ninput.kind, gen, self.token, gain=ninput.gain)
        self.reader = reader
        ninput._bind(reader)

    def stop(self, cleanup: bool = True) -> None:
        self._cleanup = cleanup
        self.reader.stop()

    def _do_cleanup(self) -> None:
        if self._cleaned:
            return
        self._cleaned = True
        try:
            self.source.cleanup()
        except Exception:
            _log.exception("error while cleaning up the audio source")

    def adopt(self, source: Any, ninput: Any) -> "_NativePlayback":
        """`replace_source` на тот же пайп: читатель остаётся, меняются источник (обёртка) и громкость."""
        new = _NativePlayback(self.target, self.gen, source, self.after, ninput, reader=self.reader, token=self.token)
        if self.ninput is not ninput:  # библиотека могла отдать тот же объект: его привязку к читателю не снимаем
            self.ninput._bind(None)
        self.exited.set()  # читатель теперь у нового; у прежнего нет ни потока, ни cleanup
        self._settled = True
        return new

    def release_detached(self) -> None:
        """`replace_source` на другой источник: читатель остановлен, непрочитанное отдано прежнему источнику."""
        self.ninput._bind(None)
        raw, partial = self.reader.detach()
        # непрочитанное принадлежит владельцу пайпа: внешняя обёртка (PCMVolumeTransformer, свой класс) читает через него
        hook = getattr(self.origin, "_lolka_native_detached", None) or getattr(self.source, "_lolka_native_detached", None)
        if hook is not None:
            try:
                hook(raw, partial)
            except Exception:
                _log.exception("error while handing the stream back to the audio source")
        self._cleanup = False
        self._settled = True
        self.exited.set()

    def settle(self, natural: bool, error: Optional[Exception]) -> Optional[Exception]:
        with self._settle_lock:
            if self._settled:
                return self._result
            self._settled = True
            err = error
            try:
                self.reader.wait(int(AFTER_JOIN_TIMEOUT * 1000))
                if natural:
                    err = self._natural_error(err)
                if self._cleanup:
                    self._do_cleanup()
            except Exception as exc:
                _log.exception("voice: native playback finish failed")
                err = err or exc
            finally:
                self.ninput._bind(None)
                self.exited.set()
            self._result = err
            return err

    def _natural_error(self, error: Optional[Exception]) -> Optional[Exception]:
        """Источник доиграл сам: код выхода ffmpeg важнее ошибки разбора (приоритет как у Python-пути)."""
        failed = self.reader.result()["state"] == "error"
        finished = getattr(self.source, "_lolka_native_finished", None)
        if finished is not None:
            try:
                # читатель споткнулся сам, ffmpeg обычно ещё жив: код выхода не ждём, берём только уже известный
                finished(0.0 if failed else AFTER_JOIN_TIMEOUT)
            except Exception:
                _log.exception("error while waiting for the audio source to finish")
        current = getattr(self.source, "_current_error", None)
        if isinstance(current, Exception):
            return current
        if error is not None:
            return error
        res = self.reader.result()
        if res["state"] == "error":
            return MediaStreamError("ffmpeg output: " + (res["message"] or f"os error {res['os_error']}"))
        return None


def _native_input_of(source: Any) -> Optional[Any]:
    hook = getattr(source, "_lolka_native_input", None)
    if hook is None:
        return None
    try:
        return hook()
    except Exception:
        _log.debug("native input is unavailable, falling back to the Python reader", exc_info=True)
        return None


def _make_playback(target: Any, gen: int, source: Any, after: Optional[AfterCallback], wait_for: Optional[_Playback] = None) -> _Playback:
    """Выбрать путь: нативный читатель, если источник его предлагает и ядро смогло открыть пайп, иначе Python-поток."""
    ninput = _native_input_of(source)
    if ninput is not None:
        try:
            return _NativePlayback(target, gen, source, after, ninput)
        except Exception:
            _log.debug("native reader did not start, falling back to the Python reader", exc_info=True)
    return _PyPlayback(target, gen, source, after, wait_for=wait_for)


_APPLICATIONS = ("voip", "audio", "lowdelay")
_BANDWIDTHS = ("narrow", "medium", "wide", "superwide", "full")
_SIGNALS = ("auto", "voice", "music")


def _encoder_kwargs(options: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Параметры `play()` -> аргументы `set_encoder` ядра. Неверное значение - `ValueError` до любых действий над плеером."""
    o = dict(options or {})
    for key, allowed in (("application", _APPLICATIONS), ("bandwidth", _BANDWIDTHS), ("signal_type", _SIGNALS)):
        if key in o and o[key] not in allowed:
            raise ValueError(f"unknown {key}: {o[key]!r} (expected one of {', '.join(allowed)})")
    fec = bool(o.get("fec", True))
    loss = o.get("expected_packet_loss", 0.15)
    return {
        "application": o.get("application", "audio"),
        "bitrate": int(o.get("bitrate", 128)),
        "fec": fec,
        "packet_loss": max(0, min(100, int(float(loss) * 100))),
        "bandwidth": o.get("bandwidth", "full"),
        "signal_type": o.get("signal_type", "auto"),
    }


class _SourcePlayer:
    """Источник и поток-читатель поверх нативной цели (Sender или Feed)."""

    _end_event = ""

    def __init__(self, target: Any) -> None:
        self._target = target
        self._lock = threading.RLock()
        self._playback: Optional[_Playback] = None
        self._gen = 1
        self._paused = False
        self._frozen_played = 0
        self._closed = False
        target.set_generation(self._gen)
        self._unsubscribe = pump.subscribe(self._end_event, target.id, None, self._on_end)

    def _on_end(self, ev: tuple) -> None:
        """Нативное событие: пейсер дошёл до маркера конца источника."""
        with self._lock:
            pb = self._playback
            if pb is None or pb.token != ev[2]:
                return
            self._playback = None
            self._paused = False
            self._frozen_played = self._target.played_samples(pb.gen)
            pb.stop(cleanup=True)
        dispatch_after(pb, pb.error, natural=True)

    def _drop_current(self) -> None:
        """Под lock: бросить кадры текущего поколения (читатель прежнего источника выйдет сам)."""
        self._gen = next(_generations)
        self._target.set_generation(self._gen)

    def set_source(self, source: Any, after: Optional[AfterCallback] = None, encoder_options: Optional[Dict[str, Any]] = None) -> None:
        """Начать проигрывать `source`; текущий источник (если есть) останавливается.

        `encoder_options` - параметры кодирования PCM-источника (`application`, `bitrate`, `fec`,
        `expected_packet_loss`, `bandwidth`, `signal_type`); Opus-источнику они не нужны.
        """
        passthrough = bool(source.is_opus())
        kwargs = _encoder_kwargs(encoder_options)  # неверная опция не должна молча убить текущий источник
        with self._lock:
            self._check_open()
            self._before_set_source()
            old = self._playback
            self._drop_current()
            if not passthrough:
                self._target.set_encoder(**kwargs)
            self._playback = _make_playback(self._target, self._gen, source, after, wait_for=old)
            self._paused = False
            self._frozen_played = 0
            if old is not None:
                old.stop(cleanup=True)
        if old is not None:
            dispatch_after(old, None)

    def play_if_idle(self, source: Any, after: Optional[AfterCallback] = None, encoder_options: Optional[Dict[str, Any]] = None) -> bool:
        """Атомарно: поставить источник, только если ничего не играет (источник на паузе и подписку на трансляцию без звука можно заменить).

        `False` - уже играет, ничего не изменено. Проверка и замена идут под одним замком: два потока не заменят
        источник друг у друга.
        """
        with self._lock:
            if self.is_playing:
                return False
            self.set_source(source, after, encoder_options)
            return True

    def _before_set_source(self) -> None:
        pass

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("the player is closed")

    def replace_source(self, source: Any) -> None:
        """Подменить источник «на лету».

        Без `cleanup()` прежнего источника (его может оборачивать новый, как в `vc.source = PCMVolumeTransformer(vc.source)`),
        с сохранением `after`, паузы и счётчика кадров. Прочитанные вперёд кадры прежнего источника доигрываются
        (они уже в Opus; теряется максимум кадр, который читался в момент подмены), кодер сохраняется. Новый читатель
        стартует, только когда прежний вышел из своего последнего `read()`.
        """
        with self._lock:
            self._check_replace()
            old = self._playback
            if old is None:
                raise ValueError("nothing is being played")
            self._playback = self._replacement(old, source)

    def _replacement(self, old: _Playback, source: Any) -> _Playback:
        """Под lock: playback для `replace_source`. Тот же пайп - читатель остаётся, иначе прежний читатель останавливается
        (нативный отдаёт непрочитанное прежнему источнику), а новый источник выбирает путь сам."""
        if isinstance(old, _NativePlayback):
            ninput = _native_input_of(source)
            if ninput is not None and ninput.origin is old.origin and ninput.kind == old.ninput.kind:
                try:
                    return old.adopt(source, ninput)
                except Exception:
                    _log.debug("native reader could not be kept, switching to the Python reader", exc_info=True)
            old.release_detached()
            if ninput is not None:
                try:
                    return _NativePlayback(self._target, self._gen, source, old.after, ninput)
                except Exception:
                    _log.debug("native reader did not start, falling back to the Python reader", exc_info=True)
            return _PyPlayback(self._target, self._gen, source, old.after)
        # прежним читает Python-поток: он мог стоять в read() того же пайпа, поэтому новый тоже идёт Python-путём
        new = _PyPlayback(self._target, self._gen, source, old.after, wait_for=old)
        old.stop(cleanup=False)
        return new

    def _check_replace(self) -> None:
        pass

    @property
    def source(self) -> Optional[Any]:
        pb = self._playback
        return pb.source if pb is not None else None

    def _reader_stats(self) -> Optional[Dict[str, Any]]:
        """Счётчики нативного читателя текущего источника (`None` - источник читает Python-поток или ничего не играет)."""
        pb = self._playback
        reader = pb.reader if pb is not None else None
        return dict(reader.result()) if reader is not None else None

    @property
    def is_playing(self) -> bool:
        return self._playback is not None and not self._paused

    @property
    def is_paused(self) -> bool:
        return self._playback is not None and self._paused

    @property
    def played_frames(self) -> int:
        """Сколько 20-мс кадров текущего источника взято из него (тишина, которая не уходит в эфир, включена)."""
        with self._lock:
            if self._playback is None:
                return self._frozen_played // SAMPLES_PER_FRAME
            return self._target.played_samples(self._gen) // SAMPLES_PER_FRAME

    def stop_source(self) -> None:
        """Остановить источник и вызвать его `after`."""
        with self._lock:
            pb = self._playback
            if pb is None:
                return
            self._playback = None
            self._paused = False
            self._frozen_played = self._target.played_samples(pb.gen)
            self._drop_current()
            pb.stop(cleanup=True)
        dispatch_after(pb, None)

    def pause(self) -> None:
        with self._lock:
            self._paused = True
            self._target.pause()

    def resume(self) -> None:
        with self._lock:
            self._paused = False
            self._target.resume()

    def close(self) -> None:
        """Освободить нативные объекты; источник останавливается без вызова `after`."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            pb, self._playback = self._playback, None
            if pb is not None:
                pb.stop(cleanup=True)
        if pb is not None:
            dispatch_after(pb, None, call_after=False)
        self._unsubscribe()
        self._target.close()


class Player(_SourcePlayer):
    """Исходящий звук комнаты: один отправитель на VoiceClient, переживает WebRTC-сессии и переезды."""

    _end_event = "sender_end"

    def __init__(self) -> None:
        init()
        self.sender = _core.Sender()
        self._feed: Optional["FeedPlayer"] = None
        self._feed_after: Optional[AfterCallback] = None
        self._sink: Any = None
        super().__init__(self.sender)

    # сессия

    def attach(self, sink: Any, pt: int, ssrc: int, mid: str, mid_ext: int, level_ext: int) -> None:
        """Подключить send-трек новой сессии: часы отправки и RTP-состояние переживают смену сессии."""
        with self._lock:
            self._sink = sink
            self.sender.attach(sink, pt, ssrc, mid, mid_ext, level_ext)

    def detach(self, sink: Any = None) -> None:
        """Отключить send-трек. С `sink` - только если он всё ещё текущий (старая сессия не отключит новую)."""
        with self._lock:
            if sink is not None and self._sink is not sink:
                return
            self._sink = None
            self.sender.detach()

    # трансляция

    @property
    def feed(self) -> Optional["FeedPlayer"]:
        return self._feed

    def _before_set_source(self) -> None:
        self._leave_feed_locked()

    def _check_replace(self) -> None:
        if self._feed is not None:
            raise ValueError("the player follows a feed, change the source of the feed")

    def _leave_feed_locked(self) -> Optional[AfterCallback]:
        feed, self._feed = self._feed, None
        after, self._feed_after = self._feed_after, None
        if feed is None:
            return None
        self.sender.follow(None)
        self._paused = False
        dispatch_leave(after)
        return after

    def follow(self, feed: "FeedPlayer", after: Optional[AfterCallback] = None) -> None:
        """Играть то, что играет `feed`, с текущего места, вместо своего источника или прежней трансляции.

        Прежний источник (с его `after`) и прежняя трансляция (с её `after`) отбрасываются.
        """
        with self._lock:
            self._check_open()
            old = self._playback
            self._playback = None
            old_feed, old_after = self._feed, self._feed_after
            self._feed, self._feed_after = feed, after
            self._frozen_played = 0
            self._drop_current()
            self.sender.follow(feed.feed)
            self._paused = False
            if old is not None:
                old.stop(cleanup=True)
        if old is not None:
            dispatch_after(old, None)
        if old_feed is not None:
            dispatch_leave(old_after)

    def follow_if_idle(self, feed: "FeedPlayer", after: Optional[AfterCallback] = None) -> bool:
        """Атомарно: подписаться на `feed`, только если ничего не играет.

        Уже подписан на этот `feed` - ничего не меняется и результат `True`. `False` - играет что-то другое, ничего
        не изменено. Проверка и подписка идут под одним замком.
        """
        with self._lock:
            if self._feed is feed:
                return True
            if self.is_playing:
                return False
            self.follow(feed, after)
            return True

    def leave_feed(self) -> None:
        """Выйти из трансляции: уйдёт хвост тишины, `after` канала будет вызван."""
        with self._lock:
            self._leave_feed_locked()

    # переопределения для режима подписки

    @property
    def source(self) -> Optional[Any]:
        feed = self._feed
        if feed is not None:
            return feed.source
        return super().source

    @property
    def is_playing(self) -> bool:
        feed = self._feed
        if feed is not None:
            return feed.is_playing and not self._paused
        return super().is_playing

    @property
    def is_paused(self) -> bool:
        feed = self._feed
        if feed is not None:
            return self._paused or feed.is_paused
        return super().is_paused

    @property
    def played_frames(self) -> int:
        feed = self._feed
        if feed is not None:
            return feed.played_frames
        return super().played_frames

    def stop_source(self) -> None:
        with self._lock:
            if self._feed is not None:
                self._leave_feed_locked()
                return
        super().stop_source()

    def stats(self) -> Dict[str, Any]:
        """Счётчики отправки: `packets_sent`, `bytes_sent`, `underruns`, `late_ticks`, `bursts`, `resyncs`,
        `silent_skipped`, `drops`, `queued_frames` и состояние трансляции."""
        data = dict(self.sender.stats())
        skipped = data.pop("skipped", 0)
        data["broadcast"] = self._feed is not None
        data["broadcast_skipped"] = skipped
        data["reader"] = self._reader_stats()
        return data

    def close(self) -> None:
        with self._lock:
            self._leave_feed_locked()
        super().close()


class FeedPlayer(_SourcePlayer):
    """Один источник на много комнат: читается и кодируется один раз, кадры раздаются подписанным `Player`.

    Внутренний строительный блок для трансляции (`Player.follow(feed_player)`). Ядро считает «играбельных»
    подписчиков (sink открыт, нет паузы) и шлёт событие при их смене; автопаузу (`no_subscriber='pause'`) и
    статусы реализует этот класс: без играбельных подписчиков Feed стоит на паузе и не тратит источник.
    """

    _end_event = "feed_end"
    NO_SUBSCRIBER_MODES = ("pause", "play")

    def __init__(self, no_subscriber: str = "pause") -> None:
        if no_subscriber not in self.NO_SUBSCRIBER_MODES:
            raise ValueError(f"no_subscriber must be one of {', '.join(self.NO_SUBSCRIBER_MODES)}")
        init()
        self.no_subscriber = no_subscriber
        self.feed = _core.Feed()
        self._auto_paused = False
        super().__init__(self.feed)
        self._unsubscribe_playable = pump.subscribe("feed_playable", self.feed.id, None, self._on_playable)

    def play(self, source: Any, after: Optional[AfterCallback] = None, encoder_options: Optional[Dict[str, Any]] = None) -> None:
        self.set_source(source, after, encoder_options)

    def set_source(self, source: Any, after: Optional[AfterCallback] = None, encoder_options: Optional[Dict[str, Any]] = None) -> None:
        super().set_source(source, after, encoder_options)
        with self._lock:
            # новое поколение сняло паузу ядра; автопауза определяется по текущим подписчикам
            self._auto_paused = False
            self._evaluate_locked(self.feed.stats()["playable"])

    def stop(self) -> None:
        self.stop_source()

    def _evaluate_locked(self, playable: int) -> None:
        """Под lock: пауза ядра = ручная пауза или автопауза без играбельных подписчиков."""
        self._auto_paused = self.no_subscriber == "pause" and playable == 0 and self._playback is not None
        if self._paused or self._auto_paused:
            self.feed.pause()
        else:
            self.feed.resume()

    def _on_playable(self, ev: tuple) -> None:
        with self._lock:
            if self._closed:
                return
            self._evaluate_locked(ev[2])

    def pause(self) -> None:
        with self._lock:
            self._paused = True
            self._evaluate_locked(self.feed.stats()["playable"])

    def resume(self) -> None:
        with self._lock:
            self._paused = False
            self._evaluate_locked(self.feed.stats()["playable"])

    def _on_end(self, ev: tuple) -> None:
        super()._on_end(ev)
        with self._lock:
            if self._playback is None:
                self._auto_paused = False

    def stop_source(self) -> None:
        super().stop_source()
        with self._lock:
            self._auto_paused = False

    @property
    def status(self) -> str:
        """`idle`, `buffering` (источник прогревается), `playing`, `paused` (ручная пауза), `autopaused` (нет играбельных подписчиков)."""
        if self._playback is None:
            return "idle"
        if self._paused:
            return "paused"
        if self._auto_paused:
            return "autopaused"
        # publishing сбрасывается при смене поколения и паузе, в отличие от накопительного frames_published
        return "playing" if self.feed.stats()["publishing"] else "buffering"

    @property
    def subscribers(self) -> int:
        return self.feed.subscribers

    @property
    def playable(self) -> int:
        """Сколько подписчиков сейчас играют: sink открыт и нет собственной паузы."""
        return self.feed.stats()["playable"]

    def stats(self) -> Dict[str, Any]:
        data = dict(self.feed.stats())
        data["status"] = self.status
        data["reader"] = self._reader_stats()
        return data

    def close(self) -> None:
        self._unsubscribe_playable()
        super().close()
