"""Нативное медиа-ядро голоса и общий голосовой слой для lolka.py и pylolka.

Внутренний API (`VoiceSession`, `Player`, `FeedPlayer`, `RemoteAudio`, `RemoteAudioTrack`, `PcmSubscription`) предназначен
только для библиотек. Пакет не зависит от своего имени: все импорты относительные.
"""

import os

from ._loader import load_core
from ._version import __version__

_core = load_core(__package__, os.path.dirname(os.path.abspath(__file__)))

if _core.__version__ != __version__:
    raise ImportError(f"native voice core {_core.__version__} does not match the Python layer {__version__}")

from ._core import MODE_NONE, MODE_PCM, VoiceNativeError, build_info, stats  # noqa: E402,F401
from .errors import MediaStreamError, VoiceSessionError  # noqa: E402,F401
from .player import FeedPlayer, Player  # noqa: E402,F401
from .receive import PcmSubscription, Receiver, RemoteAudio, RemoteAudioTrack  # noqa: E402,F401
from .session import VoiceSession  # noqa: E402,F401

from .lifecycle import init, shutdown  # noqa: E402,F401
