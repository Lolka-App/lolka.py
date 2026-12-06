"""
The MIT License (MIT)

Copyright (c) 2015-present Rapptz

Permission is hereby granted, free of charge, to any person obtaining a
copy of this software and associated documentation files (the "Software"),
to deal in the Software without restriction, including without limitation
the rights to use, copy, modify, merge, publish, distribute, sublicense,
and/or sell copies of the Software, and to permit persons to whom the
Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
DEALINGS IN THE SOFTWARE.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import threading
from typing import Any, Callable, List, Optional, Tuple, TYPE_CHECKING, Union

from .errors import ClientException
from .player import AudioBroadcast, AudioSource

if TYPE_CHECKING:
    from .client import Client
    from .guild import Guild
    from .state import ConnectionState
    from .user import ClientUser
    from .opus import APPLICATION_CTL, BAND_CTL, SIGNAL_CTL
    from .channel import StageChannel, VoiceChannel
    from . import abc

    from .types.voice import (
        GuildVoiceState as GuildVoiceStatePayload,
        VoiceServerUpdate as VoiceServerUpdatePayload,
    )

    VocalGuildChannel = Union[VoiceChannel, StageChannel]

__all__ = (
    'VoiceProtocol',
    'VoiceClient',
)


_log = logging.getLogger(__name__)


def _to_int(value: Any) -> Any:
    try:
        return int(value)
    except (TypeError, ValueError):
        return value


class VoiceProtocol:
    """A class that represents the Discord voice protocol.

    This is an abstract class. The library provides a concrete implementation
    under :class:`VoiceClient`.

    This class allows you to implement a protocol to allow for an external
    method of sending voice, such as Lavalink_ or a native library implementation.

    These classes are passed to :meth:`abc.Connectable.connect <VoiceChannel.connect>`.

    .. _Lavalink: https://github.com/freyacodes/Lavalink

    Parameters
    ------------
    client: :class:`Client`
        The client (or its subclasses) that started the connection request.
    channel: :class:`abc.Connectable`
        The voice channel that is being connected to.
    """

    def __init__(self, client: Client, channel: abc.Connectable) -> None:
        self.client: Client = client
        self.channel: abc.Connectable = channel

    async def on_voice_state_update(self, data: GuildVoiceStatePayload, /) -> None:
        """|coro|

        An abstract method that is called when the client's voice state
        has changed. This corresponds to ``VOICE_STATE_UPDATE``.

        .. warning::

            This method is not the same as the event. See: :func:`on_voice_state_update`

        Parameters
        ------------
        data: :class:`dict`
            The raw :ddocs:`voice state payload <resources/voice#voice-state-object>`.
        """
        raise NotImplementedError

    async def on_voice_server_update(self, data: VoiceServerUpdatePayload, /) -> None:
        """|coro|

        An abstract method that is called when initially connecting to voice.
        This corresponds to ``VOICE_SERVER_UPDATE``.

        Parameters
        ------------
        data: :class:`dict`
            The raw :ddocs:`voice server update payload <topics/gateway-events#voice-server-update>`.
        """
        raise NotImplementedError

    async def connect(self, *, timeout: float, reconnect: bool, self_deaf: bool = False, self_mute: bool = False) -> None:
        """|coro|

        An abstract method called when the client initiates the connection request.

        When a connection is requested initially, the library calls the constructor
        under ``__init__`` and then calls :meth:`connect`. If :meth:`connect` fails at
        some point then :meth:`disconnect` is called.

        Within this method, to start the voice connection flow it is recommended to
        use :meth:`Guild.change_voice_state` to start the flow. After which,
        :meth:`on_voice_server_update` and :meth:`on_voice_state_update` will be called.
        The order that these two are called is unspecified.

        Parameters
        ------------
        timeout: :class:`float`
            The timeout for the connection.
        reconnect: :class:`bool`
            Whether reconnection is expected.
        self_mute: :class:`bool`
            Indicates if the client should be self-muted.

            .. versionadded:: 2.0
        self_deaf: :class:`bool`
            Indicates if the client should be self-deafened.

            .. versionadded:: 2.0
        """
        raise NotImplementedError

    async def disconnect(self, *, force: bool) -> None:
        """|coro|

        An abstract method called when the client terminates the connection.

        See :meth:`cleanup`.

        Parameters
        ------------
        force: :class:`bool`
            Whether the disconnection was forced.
        """
        raise NotImplementedError

    def cleanup(self) -> None:
        """This method *must* be called to ensure proper clean-up during a disconnect.

        It is advisable to call this from within :meth:`disconnect` when you are
        completely done with the voice protocol instance.

        This method removes it from the internal state cache that keeps track of
        currently alive voice clients. Failure to clean-up will cause subsequent
        connections to report that it's still connected.
        """
        key_id, _ = self.channel._get_voice_client_key()
        self.client._connection._remove_voice_client(key_id)


class VoiceClient(VoiceProtocol):
    """Represents a lolka voice connection over WebRTC.

    You do not create these, you typically get them from
    e.g. :meth:`VoiceChannel.connect`.

    Voice in lolka works over WebRTC (not Discord UDP/libsodium) and needs UDP access to the voice
    servers. The media core is a native library that ships inside ``lolka.py`` (no extra
    dependencies, no libopus, no aiortc). The public interface stays compatible with
    discord.py's :class:`VoiceClient`, so existing bots keep working after
    ``import lolka as discord``.

    Audio is sent without extra work wherever possible: Opus based AudioSources
    (``is_opus()`` returns ``True``, e.g. :class:`FFmpegOpusAudio`) are sent as is,
    without decoding or re-encoding. PCM based AudioSources
    (:class:`FFmpegPCMAudio`) are encoded to Opus exactly once with the parameters
    given to :meth:`play`. The libopus library is not required. Nothing is sent
    while nothing is playing, while paused and during digital silence.

    To play one track in many channels, give an :class:`AudioBroadcast` to :meth:`play`: the
    source is then read and encoded once for all the channels that play it, see :attr:`broadcast`.

    Receiving other participants' audio is off until it is asked for: assigning
    :attr:`on_receive_track` turns it on (it stays on until the end of the session).
    Without it the client does not create a receiving transport at all.

    Attributes
    -----------
    session_id: :class:`str`
        The voice connection session ID.
    token: :class:`str`
        The voice connection token.
    endpoint: :class:`str`
        The voice signaling endpoint we are connecting to.
    channel: Union[:class:`VoiceChannel`, :class:`StageChannel`]
        The voice channel connected to.
    on_receive_track: Optional[Callable]
        Optional callback ``(track, user_id, producer_id)`` invoked for every
        incoming audio track that is consumed from other participants (video is
        never consumed). ``track`` is a ``RemoteAudioTrack``; the callback may be a
        coroutine function. ``await track.recv()`` returns the next 20 ms frame as an
        ``av.AudioFrame`` (s16, stereo, 48 kHz) until it raises :class:`MediaStreamError`
        (the participant left); ``track.stop()`` stops receiving it, ``track.on('ended', cb)``
        calls ``cb`` when it is over. Every call of the callback gets its own track. The track
        only delivers frames from the moment it was handed over and keeps up to half a second
        of them, so read it or call ``track.stop()`` when you are not interested in it.
        Assigning a callback turns receiving on; participants already in the channel are
        handed over right away.
    """

    channel: VocalGuildChannel

    # WebRTC voice does not use PyNaCl/davey; kept for client.py compatibility.
    warn_nacl: bool = False
    warn_dave: bool = False

    #: Discord UDP encryption modes; there are none for the WebRTC transport.
    supported_modes: Tuple[str, ...] = ()

    def __init__(self, client: Client, channel: abc.Connectable) -> None:
        try:
            from . import _lolka_voice as _lv
        except ImportError as exc:
            raise RuntimeError(f'voice is not available: {exc} (reinstall "lolka.py")') from exc

        super().__init__(client, channel)
        self._lv = _lv
        state = client._connection
        self.loop: asyncio.AbstractEventLoop = state.loop
        self._state: ConnectionState = state

        self._session_id: Optional[str] = None
        self._token: Optional[str] = None
        self._endpoint: Optional[str] = None
        self._state_ready: asyncio.Event = asyncio.Event()
        self._server_ready: asyncio.Event = asyncio.Event()

        self._conn: Optional[Any] = None  # _lolka_voice.VoiceSession
        # the sender of the room: one for the whole life of the client, it moves to the new session on a migration
        self._player: Optional[Any] = None
        self._broadcast: Optional[AudioBroadcast] = None
        self._connected: bool = False
        self._timeout: float = 30.0
        # migrations to a new voice server run one at a time
        self._migrate_lock: asyncio.Lock = asyncio.Lock()
        self._tasks: set[asyncio.Task] = set()
        self._request_timeout: float = 15.0
        # The backend moves the bot between rooms by kicking it from the old SFU
        # room and issuing a new token (VOICE_STATE_UPDATE, then
        # VOICE_SERVER_UPDATE with the same endpoint on the same instance).
        self._room_changed: bool = False
        self._channel_id: Any = getattr(channel, 'id', None)
        self._moved: asyncio.Event = asyncio.Event()
        # joining a broadcast reads and rolls back ``_broadcast``: one thread at a time
        self._subscribe_lock = threading.Lock()
        self._kick_grace: float = 5.0
        self._disconnecting: bool = False
        self._left: asyncio.Event = asyncio.Event()
        self._leave_wait: float = 1.5

        self._on_receive_track: Optional[Callable[[Any, Any, Any], Any]] = None

        # producer_id -> (the audio source of the session, user_id); the callback gets ``source.track()`` on every delivery
        self._remote_tracks: dict[str, tuple[Any, Any]] = {}
        # producer_id -> the callback the track was handed to (no double delivery, A -> B replays)
        self._delivered_to: dict[str, Any] = {}

    @property
    def on_receive_track(self) -> Optional[Callable[[Any, Any, Any], Any]]:
        """Optional[Callable]: callback ``(track, user_id, producer_id)`` for incoming audio tracks.

        Assigning a callback turns receiving on; see the class documentation.
        """
        return self._on_receive_track

    @on_receive_track.setter
    def on_receive_track(self, callback: Optional[Callable[[Any, Any, Any], Any]]) -> None:
        self._on_receive_track = callback
        if callback is None:
            return
        self._call_in_loop(self._want_receive)

    def _call_in_loop(self, func: Callable[..., Any], *args: Any) -> None:
        try:
            in_loop = asyncio.get_running_loop() is self.loop
        except RuntimeError:
            in_loop = False
        if in_loop:
            func(*args)
        else:
            self.loop.call_soon_threadsafe(func, *args)

    def _receive_wanted(self) -> bool:
        return self._on_receive_track is not None

    def _want_receive(self) -> None:
        """Turn receiving on in the live session and hand the known tracks to the callback (runs in the event loop)."""
        cb = self._on_receive_track
        if cb is not None:
            # tracks consumed while there was no callback, or while another one was assigned
            for producer_id, (source, uid) in list(self._remote_tracks.items()):
                if self._delivered_to.get(producer_id) != cb:
                    self._deliver(cb, source.track(), uid, producer_id)
        conn = self._conn
        if conn is not None:
            conn.request_receive()

    # tasks

    def _spawn(self, coro: Any, name: Optional[str] = None) -> asyncio.Future:
        task = asyncio.ensure_future(coro, loop=self.loop)
        if name is not None and isinstance(task, asyncio.Task):
            task.set_name(name)
        self._tasks.add(task)
        task.add_done_callback(self._task_done)
        return task

    def _task_done(self, task: asyncio.Future) -> None:
        self._tasks.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            _log.error('unhandled error in voice task %s', task.get_name() if isinstance(task, asyncio.Task) else task, exc_info=exc)

    @property
    def guild(self) -> Guild:
        """:class:`Guild`: The guild we're connected to."""
        return self.channel.guild

    @property
    def user(self) -> ClientUser:
        """:class:`ClientUser`: The user connected to voice (i.e. ourselves)."""
        return self._state.user  # type: ignore

    @property
    def session_id(self) -> Optional[str]:
        return self._session_id

    @property
    def token(self) -> Optional[str]:
        return self._token

    @property
    def endpoint(self) -> Optional[str]:
        return self._endpoint

    @property
    def ssrc(self) -> int:
        """:class:`int`: Always ``0``, there is no RTP SSRC handshake on the WebRTC transport."""
        return 0

    @property
    def mode(self) -> str:
        """:class:`str`: The transport mode, always ``'webrtc'``."""
        return 'webrtc'

    @property
    def secret_key(self) -> List[int]:
        """List[:class:`int`]: Always empty, encryption is handled by WebRTC (DTLS-SRTP)."""
        return []

    @property
    def ws(self) -> None:
        """Always ``None``, there is no Discord voice websocket on the WebRTC transport."""
        return None

    @property
    def voice_privacy_code(self) -> Optional[str]:
        """Always ``None``, there is no DAVE session on the WebRTC transport."""
        return None

    @property
    def timeout(self) -> float:
        return self._timeout

    def checked_add(self, attr: str, value: int, limit: int) -> None:
        """Adds ``value`` to ``attr``, wrapping it to ``0`` once it passes ``limit``."""
        val = getattr(self, attr)
        if val + value > limit:
            setattr(self, attr, 0)
        else:
            setattr(self, attr, val + value)

    @property
    def latency(self) -> float:
        """:class:`float`: Voice latency in seconds.

        Not tracked for the WebRTC transport; returns ``0.0``.
        Kept for discord.py API compatibility.
        """
        return 0.0

    @property
    def average_latency(self) -> float:
        """:class:`float`: Average voice latency in seconds (see :attr:`latency`)."""
        return 0.0

    # connection related

    async def on_voice_state_update(self, data: GuildVoiceStatePayload) -> None:
        session_id = data.get('session_id')
        raw_channel_id = data.get('channel_id')
        if raw_channel_id is None:
            if self._disconnecting:
                self._left.set()
                return
            if not self._state_ready.is_set():
                # a late "left the channel" of the previous session of this guild
                return
            self._session_id = session_id
            # we were disconnected from outside (kick/move/delete)
            self._spawn(self._teardown(), name='voice-teardown')
            return
        self._session_id = session_id
        channel_id = int(raw_channel_id)
        if channel_id != self._channel_id:
            # also while the first session is still coming up (connect())
            if self._connected or self._conn is not None:
                self._room_changed = True
            self._channel_id = channel_id
            new_channel = self.guild.get_channel(channel_id)
            if new_channel is not None:
                self.channel = new_channel  # type: ignore
        self._state_ready.set()

    async def on_voice_server_update(self, data: VoiceServerUpdatePayload) -> None:
        token = data.get('token')
        endpoint = data.get('endpoint')
        if not token or not endpoint:
            _log.warning('Awaiting voice server endpoint...')
            return
        # A repeated VOICE_SERVER_UPDATE for an already connected client means
        # that the voice server changed (failover or the channel moved to another
        # instance) or that the bot was moved to another room (new token for the
        # new room, possibly on the same instance): rebuild the session. A token
        # change alone keeps the session (the backend reissues the token on every
        # VOICE_STATE_UPDATE, e.g. on self_mute).
        server_changed = self._connected and (endpoint != self._endpoint or self._room_changed)
        self._token = token
        self._endpoint = endpoint
        self._server_ready.set()
        if server_changed:
            self._room_changed = False
            self._moved.set()
            self._spawn(self._migrate(), name='voice-migrate')

    def _make_conn(self, endpoint: str, token: str) -> Any:
        if self._player is None:
            self._player = self._lv.Player()
        conn = self._lv.VoiceSession(
            endpoint,
            token,
            player=self._player,
            receive=self._receive_wanted(),
            on_closed=lambda reason: self._spawn(self._on_conn_closed(conn, reason), name='voice-conn-closed'),
            on_track_ended=self._forget_producer,
            on_track=self._handle_track,
            request_timeout=self._request_timeout,
        )
        return conn

    def _release_player(self) -> None:
        """Free the native sender of the room (the sources are already stopped, their ``after`` was called)."""
        player, self._player = self._player, None
        self._broadcast = None
        if player is not None:
            player.close()

    async def _on_conn_closed(self, conn: Any, reason: str) -> None:
        """The voice server dropped our session (kicked / connection lost).

        When the bot is being moved to another room, the new VOICE_SERVER_UPDATE
        follows and rebuilds the session (``_migrate``); otherwise the client is
        disconnected (the voice state is cleared); a lost connection is not
        re-established by the library.
        """
        if conn is not self._conn:
            return
        _log.info('voice session ended (%s)', reason)
        try:
            await asyncio.wait_for(self._moved.wait(), self._kick_grace)
        except asyncio.TimeoutError:
            pass
        else:
            return
        if self._conn is conn:
            # leave the room properly (channel=None), or the backend keeps
            # showing the bot in the channel for a while
            await self.disconnect(force=True)

    async def _migrate(self) -> None:
        """Rebuilds the WebRTC session on the new voice server / room.

        The sender is carried over to the new session, so the current
        playback (source, ``after`` callback, pause) is not interrupted.
        """
        try:
            async with self._migrate_lock:
                old = self._conn
                endpoint, token = self._endpoint, self._token
                if old is None or not self._connected or not endpoint or not token:
                    return
                if old.endpoint == endpoint and old.token == token:
                    return  # already moved (events arrived in a batch)

                _log.info('voice server changed, migrating to endpoint=%s', endpoint)
                # the sender belongs to the client, the old session only detaches its own send track
                conn = self._make_conn(endpoint, token)
                # Set the new session right away: play()/stop()/is_playing() keep
                # working with the same sender while it comes up.
                self._conn = conn
                self._drop_remote_tracks()
                try:
                    await old.close()
                except Exception:
                    pass

                try:
                    await conn.start()
                except Exception:
                    if self._conn is not conn:
                        return  # disconnected while migrating
                    _log.exception('failed to migrate to the new voice server')
                    await self.disconnect(force=True)
        finally:
            self._moved.clear()

    async def connect(self, *, reconnect: bool, timeout: float, self_deaf: bool = False, self_mute: bool = False) -> None:
        """|coro|

        Connects to the voice channel.

        ``reconnect`` is accepted for discord.py compatibility but has no effect:
        if the voice connection is lost (the voice server restarted, the network
        dropped), the client disconnects and leaves the channel; reconnecting is
        up to the bot.
        """
        self._timeout = timeout
        guild = self.channel.guild
        await guild.change_voice_state(channel=self.channel, self_mute=self_mute, self_deaf=self_deaf)
        await asyncio.wait_for(
            asyncio.gather(self._state_ready.wait(), self._server_ready.wait()),
            timeout=timeout,
        )
        if not self._endpoint or not self._token:
            raise ClientException('voice server did not provide an endpoint/token')

        _log.info('connecting to voice endpoint=%s', self._endpoint)
        conn = self._make_conn(self._endpoint, self._token)
        self._conn = conn
        try:
            await conn.start()
        except BaseException:
            await self.disconnect(force=True)
            raise
        self._connected = True
        if conn.endpoint != self._endpoint or conn.token != self._token:
            # the bot was moved while the session was coming up
            self._room_changed = False
            self._moved.set()
            self._spawn(self._migrate(), name='voice-migrate')

    def _handle_track(self, source: Any, user_id: Any, producer_id: Any) -> None:
        uid = _to_int(user_id)
        self._forget_producer(producer_id)
        # ``source`` is the audio of the participant without any view: nothing is decoded until the callback gets a
        # view (``source.track()``), and every delivery gets its own one
        self._remote_tracks[producer_id] = (source, uid)

        cb = self._on_receive_track
        if cb is not None:
            self._deliver(cb, source.track(), uid, producer_id)

    def _deliver(self, cb: Callable[..., Any], track: Any, user_id: Any, producer_id: Any) -> None:
        self._delivered_to[producer_id] = cb
        result = cb(track, user_id, producer_id)
        if inspect.isawaitable(result):
            self._spawn(result, name=f'voice-on-receive-track: {producer_id}')

    def _forget_producer(self, producer_id: str) -> None:
        """The participant's track is gone: forget it (the session ends the views that the callbacks hold)."""
        self._delivered_to.pop(producer_id, None)
        self._remote_tracks.pop(producer_id, None)

    def _drop_remote_tracks(self) -> None:
        self._remote_tracks.clear()
        self._delivered_to.clear()

    def wait_until_connected(self, timeout: Optional[float] = 30.0) -> bool:
        return self._connected

    def is_connected(self) -> bool:
        """Indicates if the voice client is connected to voice."""
        return self._connected

    async def disconnect(self, *, force: bool = False) -> None:
        """|coro|

        Disconnects this voice client from voice.
        """
        self._disconnecting = True
        self._connected = False  # no new play() from after-callbacks of stop()
        self.stop()
        conn, self._conn = self._conn, None
        try:
            if conn is not None:
                await conn.close()
        finally:
            self._drop_remote_tracks()
            self._release_player()
            left = False
            try:
                await self.channel.guild.change_voice_state(channel=None)
                left = self._state_ready.is_set()
            except Exception:
                pass
            if left:
                # The backend answers with VOICE_STATE_UPDATE(channel=null); let it
                # arrive here, otherwise it lands in the next VoiceClient of this
                # guild and tears it down.
                try:
                    await asyncio.wait_for(self._left.wait(), self._leave_wait)
                except asyncio.TimeoutError:
                    pass
            self.cleanup()

    async def move_to(self, channel: Optional[abc.Snowflake], *, timeout: Optional[float] = 30.0) -> None:
        """|coro|

        Moves you to a different voice channel.

        .. note::

            For the WebRTC transport this changes the gateway voice state to the
            target channel. Re-establishing the media session on a new room
            happens through the resulting ``VOICE_SERVER_UPDATE``.

        Parameters
        -----------
        channel: Optional[:class:`abc.Snowflake`]
            The channel to move to. If this is ``None``, it is an equivalent of calling :meth:`.disconnect`.
        timeout: Optional[:class:`float`]
            Not used for the WebRTC transport; kept for compatibility.
        """
        if channel is None:
            await self.disconnect()
            return
        if self.channel and channel.id == self.channel.id:
            return
        await self.channel.guild.change_voice_state(channel=channel)

    async def _teardown(self) -> None:
        self._connected = False
        self.stop()
        conn, self._conn = self._conn, None
        if conn is not None:
            try:
                await conn.close()
            except Exception:
                pass
        self._drop_remote_tracks()
        self._release_player()
        try:
            self.cleanup()
        except Exception:
            pass

    # audio related

    def play(
        self,
        source: Union[AudioSource, AudioBroadcast],
        *,
        after: Optional[Callable[[Optional[Exception]], Any]] = None,
        application: APPLICATION_CTL = 'audio',
        bitrate: int = 128,
        fec: bool = True,
        expected_packet_loss: float = 0.15,
        bandwidth: BAND_CTL = 'full',
        signal_type: SIGNAL_CTL = 'auto',
    ) -> None:
        """Plays an :class:`AudioSource` or an :class:`AudioBroadcast`.

        The finalizer, ``after`` is called after the source has been exhausted,
        stopped or an error occurred. It runs in a separate thread, *after*
        ``source.cleanup()``, and may be delayed by up to 2 seconds if
        ``source.read()`` hangs. It may call :meth:`play` again.

        Opus based sources (``is_opus()``, e.g. :class:`FFmpegOpusAudio`) are sent
        as is, without decoding or re-encoding; the encoder parameters below do not
        apply to them. PCM based sources are encoded to Opus once, with the
        parameters below.

        The output of :class:`FFmpegOpusAudio`, :class:`FFmpegPCMAudio` and of a :class:`PCMVolumeTransformer`
        over :class:`FFmpegPCMAudio` is read by the native core, not by Python; ``after`` then also waits
        (up to 2 seconds) for the exit code of ffmpeg, so a failure arrives as :class:`FFmpegProcessError`.
        Sources with their own ``read()`` and :class:`PCMAudio` are read in Python as before.

        With an :class:`AudioBroadcast` the channel starts playing the broadcast from the place it is at
        right now (the encoder parameters are ignored: they are set in :meth:`AudioBroadcast.play`).
        ``after`` is called once, when the channel leaves the broadcast: :meth:`stop`,
        :meth:`disconnect`, being kicked, or :meth:`play` of something else. The end of a track of the
        broadcast does not call it, the channel stays subscribed. Calling :meth:`play` with the broadcast
        the channel already plays does nothing.

        Parameters
        -----------
        source: Union[:class:`AudioSource`, :class:`AudioBroadcast`]
            The audio source we're reading from.
        after: Callable[[Optional[:class:`Exception`]], Any]
            The finalizer that is called after the stream is exhausted.
            This function must have a single parameter, ``error``, that
            denotes an optional exception that was raised during playing.

        Raises
        -------
        ClientException
            Already playing audio or not connected.
        TypeError
            Source is not a :class:`AudioSource` or :class:`AudioBroadcast`, or after is not a callable.
        ValueError
            An encoder parameter has an unknown value.
        """
        if not self.is_connected():
            raise ClientException('Not connected to voice.')
        if isinstance(source, AudioBroadcast):
            self._subscribe(source, after)
            return
        if not isinstance(source, AudioSource):
            raise TypeError(f'source must be an AudioSource not {source.__class__.__name__}')
        if after is not None and not callable(after):
            raise TypeError(f'after must be a callable not {after.__class__.__name__}')

        # ``_after`` runs in a helper thread, not in the event loop (like in
        # discord.py, where it runs in the player thread): a blocking ``after``
        # does not freeze the bot and may call :meth:`play` again.
        def _after(exc: Optional[Exception]) -> None:
            if after is not None:
                after(exc)
            elif exc is not None:
                _log.error('Error while playing audio', exc_info=exc)

        player = self._player
        if player is None or self._conn is None:
            raise ClientException('Not connected to voice.')
        try:
            started = player.play_if_idle(
                source,
                _after,
                {
                    'application': application,
                    'bitrate': bitrate,
                    'fec': fec,
                    'expected_packet_loss': expected_packet_loss,
                    'bandwidth': bandwidth,
                    'signal_type': signal_type,
                },
            )
        except RuntimeError as exc:
            if not player._closed:
                raise
            raise ClientException('Not connected to voice.') from exc
        if not started:
            raise ClientException('Already playing audio.')

    def _subscribe(self, broadcast: AudioBroadcast, after: Optional[Callable[[Optional[Exception]], Any]]) -> None:
        if after is not None and not callable(after):
            raise TypeError(f'after must be a callable not {after.__class__.__name__}')
        player = self._player
        if player is None or self._conn is None:
            raise ClientException('Not connected to voice.')

        # runs in a helper thread, like the ``after`` of a single source
        def _after(exc: Optional[Exception]) -> None:
            # the check and the removal are atomic with the subscription of this client (a new play(broadcast) may be
            # in the middle of it); the user's callback runs outside the lock
            with self._subscribe_lock:
                if self.broadcast is not broadcast:
                    broadcast._forget_client(self)
            if after is not None:
                after(exc)

        station = broadcast._get_station()
        with self._subscribe_lock:
            previous = self._broadcast
            broadcast._add_client(self)
            self._broadcast = broadcast
            try:
                followed = player.follow_if_idle(station, _after)
            except RuntimeError as exc:
                self._broadcast = previous
                broadcast._forget_client(self)
                if not player._closed:
                    raise
                raise ClientException('Not connected to voice.') from exc
            if not followed:
                self._broadcast = previous
                broadcast._forget_client(self)
                raise ClientException('Already playing audio.')

    @property
    def broadcast(self) -> Optional[AudioBroadcast]:
        """Optional[:class:`AudioBroadcast`]: The broadcast this client plays, if any."""
        player = self._player
        broadcast = self._broadcast
        if player is None or broadcast is None or player.feed is None or player.feed is not broadcast._station:
            return None
        return broadcast

    def is_playing(self) -> bool:
        """Indicates if we're currently playing audio.

        For a client that plays an :class:`AudioBroadcast` it means that the broadcast is playing and this
        channel is not paused."""
        player = self._player
        return player is not None and player.is_playing

    def is_paused(self) -> bool:
        """Indicates if we're playing audio, but if we're paused.

        For a client that plays an :class:`AudioBroadcast` it is also ``True`` when the broadcast is paused."""
        player = self._player
        return player is not None and player.is_paused

    def stop(self) -> None:
        """Stops playing audio.

        The ``after`` callback of the stopped source is called. A client that plays an
        :class:`AudioBroadcast` leaves it (only this channel stops, the others go on).
        """
        player = self._player
        if player is not None:
            player.stop_source()

    def stats(self) -> dict:
        """Counters of the outgoing audio stream and the receiving state.

        Returns
        --------
        :class:`dict`
            ``packets_sent``, ``bytes_sent``, ``underruns``, ``late_ticks``, ``bursts``,
            ``resyncs``, ``silent_skipped``, ``drops`` (frames the native queue dropped),
            ``queued_frames``, ``broadcast`` (whether the client plays an
            :class:`AudioBroadcast`), ``broadcast_skipped`` (frames this channel skipped to catch up with the
            broadcast), ``receiving`` (whether other participants' audio is received), ``consumers`` (their
            number) and ``transport_state`` (the state of the sending WebRTC transport).
            Empty when not connected.
        """
        conn = self._conn
        return conn.stats() if conn is not None else {}

    def pause(self) -> None:
        """Pauses the audio playing.

        Nothing is sent while paused, so the speaking indicator goes out. A client that plays an
        :class:`AudioBroadcast` pauses only this channel; the broadcast goes on for the others.
        """
        player = self._player
        if player is not None:
            player.pause()

    def resume(self) -> None:
        """Resumes the audio playing.

        A channel that plays an :class:`AudioBroadcast` continues from the place the broadcast is at now."""
        player = self._player
        if player is not None:
            player.resume()

    @property
    def source(self) -> Optional[AudioSource]:
        """Optional[:class:`AudioSource`]: The audio source being played, if playing.

        This property can also be used to change the audio source currently being played.
        The previous source is *not* cleaned up (the new one usually wraps it, e.g.
        ``vc.source = PCMVolumeTransformer(vc.source)``); the ``after`` callback and
        the paused state are kept.

        While the client plays an :class:`AudioBroadcast` this is the source of the broadcast, and it can only be
        changed with :attr:`AudioBroadcast.source`.
        """
        player = self._player
        return player.source if player is not None else None

    @source.setter
    def source(self, value: AudioSource) -> None:
        if not isinstance(value, AudioSource):
            raise TypeError(f'expected AudioSource not {value.__class__.__name__}.')

        player = self._player
        if player is not None and self.broadcast is not None:
            raise ClientException('the client plays a broadcast, change AudioBroadcast.source')
        if player is None or player.source is None:
            raise ValueError('Not playing anything.')
        player.replace_source(value)

    def send_audio_packet(self, data: bytes, *, encode: bool = True) -> None:
        """Not supported: raw packets cannot be sent over the WebRTC transport.

        Raises
        -------
        ClientException
            Always, use :meth:`play` instead.
        """
        raise ClientException('send_audio_packet is not supported by the WebRTC transport, use play()')
