"""
lolka API Wrapper
~~~~~~~~~~~~~~~~~~~

A wrapper for the lolka bot API — a fork of discord.py that talks to lolka by
default (REST/Gateway) and connects to lolka voice (WebRTC) instead of Discord.

:copyright: (c) 2015-present Rapptz (discord.py), lolka fork
:license: MIT, see LICENSE for more details.

"""

__title__ = 'lolka'
__author__ = 'lolka'
__license__ = 'MIT'
__copyright__ = 'Copyright 2015-present Rapptz; lolka fork'
__version__ = '0.7.1'

__path__ = __import__('pkgutil').extend_path(__path__, __name__)

import logging
from typing import NamedTuple, Literal

from .client import *
from .appinfo import *
from .user import *
from .emoji import *
from .partial_emoji import *
from .activity import *
from .channel import *
from .guild import *
from .flags import *
from .member import *
from .message import *
from .asset import *
from .errors import *
from .permissions import *
from .role import *
from .file import *
from .colour import *
from .integrations import *
from .invite import *
from .template import *
from .welcome_screen import *
from .sku import *
from .widget import *
from .object import *
from .reaction import *
from . import (
    utils as utils,
    opus as opus,
    abc as abc,
    ui as ui,
    app_commands as app_commands,
)
from .enums import *
from .embeds import *
from .mentions import *
from .shard import *
from .player import *
from .webhook import *
from .voice_client import *
from .audit_logs import *
from .raw_models import *
from .team import *
from .sticker import *
from .stage_instance import *
from .scheduled_event import *
from .interactions import *
from .components import *
from .threads import *
from .automod import *
from .poll import *
from .soundboard import *
from .subscription import *
from .presences import *
from .primary_guild import *
from .onboarding import *
from .collectible import *


class VersionInfo(NamedTuple):
    major: int
    minor: int
    micro: int
    releaselevel: Literal['alpha', 'beta', 'candidate', 'final']
    serial: int


version_info: VersionInfo = VersionInfo(major=2, minor=7, micro=1, releaselevel='final', serial=0)

logging.getLogger(__name__).addHandler(logging.NullHandler())


def __getattr__(name: str):
    # MediaStreamError lives in the native voice layer; importing it loads the native core, which must not
    # happen on ``import lolka`` (bots without voice, platforms without the core)
    if name == 'MediaStreamError':
        try:
            from ._lolka_voice.errors import MediaStreamError
        except ImportError as exc:
            # no native core on this platform: hasattr() and getattr(..., default) must keep working
            raise AttributeError(f'module {__name__!r} has no attribute {name!r}: {exc}') from exc

        return MediaStreamError
    raise AttributeError(f'module {__name__!r} has no attribute {name!r}')


# This is a backwards compatibility hack and should be removed in v3
# Essentially forcing the exception to have different base classes
# In the future, this should only inherit from ClientException
if len(MissingApplicationID.__bases__) == 1:
    MissingApplicationID.__bases__ = (app_commands.AppCommandError, ClientException)

del logging, NamedTuple, Literal, VersionInfo
