"""Исключения пакета."""

from __future__ import annotations


class MediaStreamError(Exception):
    """Трек закончился: `RemoteAudioTrack.recv()` после конца звука."""


class VoiceSessionError(RuntimeError):
    """Сессия закрыта или не смогла подняться."""
