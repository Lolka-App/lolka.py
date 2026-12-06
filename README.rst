lolka.py
========

**Fork of** `discord.py <https://github.com/Rapptz/discord.py>`_ **(MIT License, © 2015-present Rapptz).**

``lolka.py`` (imported as ``import lolka``) is a Python wrapper for the **lolka** bot API. It targets
lolka by default — no manual REST/Gateway overrides needed — decodes lolka snowflakes, and resolves
lolka CDN asset URLs. See ``LICENSE`` for licensing (the original MIT copyright is retained).

Installing
----------

**Python 3.10 or higher is required**

.. code:: sh

    # Linux/macOS
    python3 -m pip install -U lolka.py

    # Windows
    py -3 -m pip install -U lolka.py

Quick Example
-------------

.. code:: py

    import lolka

    class MyClient(lolka.Client):
        async def on_ready(self):
            print('Logged on as', self.user)

        async def on_message(self, message):
            if message.author == self.user:
                return

            if message.content == 'ping':
                await message.channel.send('pong')

    intents = lolka.Intents.default()
    intents.message_content = True
    client = MyClient(intents=intents)
    client.run('token')

Bot Example
~~~~~~~~~~~

.. code:: py

    import lolka
    from lolka.ext import commands

    intents = lolka.Intents.default()
    intents.message_content = True
    bot = commands.Bot(command_prefix='>', intents=intents)

    @bot.command()
    async def ping(ctx):
        await ctx.send('pong')

    bot.run('token')

Configuration
-------------

The defaults point at production lolka. For dev or staging, override them with environment variables:

- ``LOLKA_API_BASE`` — bot API base (default ``https://lolka.app/api/bot``)
- ``LOLKA_GATEWAY`` — gateway URL (default ``wss://lolka.app/ws/bot``)
- ``LOLKA_CDN`` — CDN for assets (default ``https://cdn.lolka.app``)
- ``LOLKA_WEB`` — web client, used for ``jump_url``, ``oauth_url`` and similar links (default ``https://lolka.app``)
- ``LOLKA_INVITE`` — invite links host (default ``https://lolka.gg``)

The lolka CDN does not resize or convert images (webp only), so ``with_size``, ``with_format`` and
``replace`` on assets validate their arguments but never change the URL.

Voice
-----

Voice works over WebRTC (lolka's voice stack), not Discord's UDP transport. The media core is a native
library that ships inside the package (see "Platforms" below): ``pip install lolka.py`` is all you need, the system
libopus is not needed, and aiortc is not used. The voice servers must be reachable over UDP.

What goes on the wire:

- Opus sources (``FFmpegOpusAudio``) are sent as is, without decoding or re-encoding. Packets of several 20 ms frames
  are split into single frames. Single frames of other lengths (10 ms, 40/60 ms SILK) are sent as is too, but the
  speaking indicator may not light up for them.
- PCM sources (``FFmpegPCMAudio``) are encoded to Opus exactly once, with the parameters of ``vc.play()``
  (``application``, ``bitrate``, ``fec``, ``expected_packet_loss``, ``bandwidth``, ``signal_type``).
- The stream is stereo, and the speaking indicator of the bot works.
- Encoder errors (and read errors of the source) are not raised from ``vc.play()``: they arrive in ``after(error)``.
- When the bot stops speaking (pause, stop, end of the source) it first sends 100 ms of silence frames, then nothing.
- When nothing is playing, on pause and in digital silence the bot sends no packets at all.
- Receiving is off until you ask for it: assigning ``vc.on_receive_track`` turns it on (it stays on until
  the end of the session). Without it the client does not even create a receiving transport.
- ``vc.stats()`` returns the counters of the outgoing stream (``packets_sent``, ``bytes_sent``, ``underruns``,
  ``late_ticks``, ``bursts``, ``resyncs``, ``silent_skipped``, ``drops``, ``queued_frames``) plus ``receiving``,
  ``consumers`` and ``transport_state``.

The API stays discord.py-compatible — ``await channel.connect()`` returns a
``VoiceClient`` that speaks lolka's WebRTC voice under the hood:

.. code:: py

    vc = await channel.connect()
    vc.play(lolka.FFmpegPCMAudio('song.mp3'))

    # receive/record other participants' audio (optional; this is what turns receiving on):
    async def on_track(track, user_id, producer_id):
        try:
            while True:
                frame = await track.recv()      # av.AudioFrame: s16, stereo, 48 kHz, 960 samples
        except lolka.MediaStreamError:
            pass                                # the participant left
    vc.on_receive_track = on_track

    ...
    await vc.disconnect()

The track passed to ``on_receive_track`` is a ``RemoteAudioTrack`` (it has the methods of an aiortc
``MediaStreamTrack``: ``kind``, ``id``, ``readyState``, ``recv()``, ``stop()``, ``on('ended', callback)``). It only delivers
frames from the moment it was handed over and keeps up to half a second of them, so read it (``await track.recv()`` in
a loop until ``lolka.MediaStreamError``) or call ``track.stop()`` if you do not need it; a track nobody reads does not
use memory or CPU beyond that. Every call of the callback gets its own track, so several readers do not take frames
from each other. Only audio producers are consumed (video is ignored). Participants who were already in the channel
when you assigned the callback are handed to it right away.

To keep a bot with many rooms light:

- play through ``FFmpegOpusAudio`` (better, ``FFmpegOpusAudio.from_probe``: Opus sources (also Opus in WebM) are then
  copied with ``-c:a copy`` without any re-encoding); ``FFmpegPCMAudio`` costs more, and ``PCMVolumeTransformer``
  costs more still because it scales every sample;
- set the volume in ffmpeg: ``FFmpegOpusAudio(..., options='-af volume=0.5')``;
- if many channels play the same thing, use one ``AudioBroadcast`` (see below) instead of a ``vc.play()`` per channel: ffmpeg then runs once, not once per channel;
- do not assign ``on_receive_track`` and do not record unless you need to;
- on Linux and macOS run the bot on uvloop (``pip install lolka.py[speed]``): ``uvloop.run(main())``
  where ``main`` does ``async with bot: await bot.start(TOKEN)``;
- Python 3.12 or newer is noticeably faster;
- ffmpeg is started with a lowered priority so it does not get in the way of sending; plan for roughly one CPU core
  per 50 voice channels when you re-encode (even more under a hard CPU limit such as a container or Kubernetes limit);
  ready Opus (``FFmpegOpusAudio`` with copy) hardly loads the CPU;
- there is no sharding for bots: a second process with the same token receives the same events as the first one and does not split the load – plan for the whole bot to run in one process.

``after`` callbacks of ``vc.play()`` run in a helper thread, after ``source.cleanup()``, so they may
block or call ``vc.play()`` again; use ``asyncio.run_coroutine_threadsafe(coro, vc.loop)`` to run a
coroutine from them. ``after`` may arrive up to 2 seconds late if the source's ``read()`` hangs.

If the voice connection is lost (the voice server restarted, the network dropped), the client disconnects
and leaves the channel; ``reconnect=True`` is accepted for compatibility but reconnecting is up to the bot.

Playing one track in many channels
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A radio or a music bot often plays the same thing in many channels at once. If every channel gets its own ``vc.play()``,
the audio is read and encoded once per channel – on a hundred channels that is several CPU cores for ffmpeg alone.
An ``AudioBroadcast`` reads and encodes the audio once and plays it in every channel you give it to:

.. code:: py

    radio = lolka.AudioBroadcast(no_subscriber='play')            # 'pause' (the default) or 'play'
    radio.play(lolka.FFmpegOpusAudio(url), after=on_track_end)

    vc = await channel.connect()
    vc.play(radio, after=on_leave)   # this channel plays the broadcast from where it is right now
    vc.pause(); vc.resume()          # only this channel
    vc.stop()                        # takes only this channel out of the broadcast (on_leave(None))

    radio.pause(); radio.resume(); radio.stop()   # in all channels at once

- Volume is the same in all channels: for a PCM source (``FFmpegPCMAudio``) you can wrap it with
  ``radio.source = lolka.PCMVolumeTransformer(radio.source)``, like ``vc.source``, but that costs CPU
  (Opus sources cannot be wrapped: set the volume in ffmpeg instead).
- ``radio.play()``, ``stop()``, ``pause()``, ``resume()`` and ``source`` work in all channels at once; ``after`` is called
  once per track, with the same rules as for ``vc.play()``. When a track ends the channels stay in the broadcast, so the next
  ``radio.play()`` – for example from ``after`` – goes to all of them.
- ``vc.play(radio)`` adds a channel and ``vc.stop()`` takes only that channel out; ``after`` of ``vc.play(radio, after=...)`` is
  called once, when the channel leaves the broadcast (not at the end of a track). ``vc.pause()`` mutes only this channel,
  and after ``vc.resume()`` it plays from where the broadcast is now, not from where it was paused.
- A channel that joins in the middle of a track hears it from the current place. A channel that cannot keep up skips ahead
  and the other channels are not affected.
- ``no_subscriber`` says what happens while nobody listens. With ``'pause'`` the broadcast waits for a listener, so a queue
  of files does not move on unheard. With ``'play'`` it keeps reading, so a listener who joins hears the live stream and not
  what was read half an hour ago – use it for a radio.
- The audio settings are shared by all channels: the volume and the encoder parameters of ``radio.play()`` apply to
  everybody, and the ``vc.play()`` encoder parameters are ignored for a broadcast. Different volume per channel needs a
  separate source for each channel.
- ``vc.broadcast`` is the broadcast of the client, ``radio.voice_clients`` are its channels, ``radio.stats()`` has the
  counters of the broadcast and ``vc.stats()`` shows ``broadcast`` and ``broadcast_skipped``.
- If ffmpeg dies, ``after(error)`` arrives once with the error, all channels go quiet but stay subscribed, and the next ``radio.play()``
  sounds in all of them.
- A broadcast works inside one process; its channels may belong to different event loops. If the bot runs in several
  processes, make a broadcast in each of them: the audio is then read once per process, not once per channel.

Platforms
~~~~~~~~~

The native core is part of the wheel (``py3-none-any``, no compiler needed): Linux x86_64 and aarch64 (glibc and musl),
macOS arm64 and x86_64, Windows x64; Python 3.10 and newer (free-threaded builds are not supported). On any other platform
``import lolka`` still works, but voice raises ``RuntimeError`` that lists the available platforms. Fork after the first voice
client is not supported (as for any multithreaded library): start worker processes before it. A bot that exits ``main``
without disconnecting still finishes in about three seconds.

What changed in 0.7.0
---------------------

- **aiortc and pymediasoup are not needed any more.** Voice runs on a native core (libdatachannel, libopus and OpenSSL are
  inside the package), so installing ``lolka.py`` no longer pulls aiortc, pymediasoup or pyOpenSSL. PyAV stays a dependency:
  ``RemoteAudioTrack.recv()`` returns ``av.AudioFrame``. The ``lolka.py[voice]`` extra is empty and kept for compatibility.
- **Only UDP.** The voice servers must be reachable over UDP; there are no TCP candidates.
- **``on_receive_track`` gives a ``RemoteAudioTrack``**, not an aiortc ``MediaStreamTrack``. The methods are the same
  (``kind``, ``id``, ``readyState``, ``await recv()``, ``stop()``, ``on('ended', ...)``); ``recv()`` raises
  ``lolka.MediaStreamError`` (it replaces ``aiortc.mediastreams.MediaStreamError``) when the track is over. You do not
  have to read a track to keep memory flat any more.
- **``user_id`` in ``on_receive_track`` is always an ``int``.** Before, the first delivery of a track got the raw value
  from the server and a repeated one an ``int``.
- **``signal_type`` of ``vc.play()`` is applied** (``'auto'``, ``'voice'``, ``'music'``).
- **``vc.stats()`` has ``drops``, ``queued_frames`` and ``transport_state``**; the other keys are unchanged.
- **A broadcast may serve channels of several event loops.**
- **FFmpeg sources are read by the core.** ``FFmpegOpusAudio``, ``FFmpegPCMAudio`` and ``PCMVolumeTransformer`` over
  ``FFmpegPCMAudio`` hand the ffmpeg pipe to the native core: it reads and parses the output (and applies the volume of
  the transformer, also while playing) in its own thread without the GIL, so the Python reader thread is gone. Your own
  ``AudioSource``, subclasses with their own ``read()``, ``PCMAudio(stream)``, nested transformers and sources that were
  already read from Python go the old way. Under a CPU quota prefer the FFmpeg classes to your own sources.
- **``after`` waits for the ffmpeg exit code** for up to 2 seconds, so a non-zero code still reaches it as
  ``FFmpegProcessError``. A broken Ogg stream from ffmpeg is a ``lolka.MediaStreamError``.
- **The tail of PCM is padded with zeros** to a whole 20 ms frame, as before.
- **Two or three more file descriptors per playing source** (the core keeps its own copy of the pipe): mind the soft
  limit of 256 on macOS when you play many sources at once (``ulimit -n``).
- The internal modules ``lolka._voice_impl``, ``_voice_media`` and ``_voice_broadcast`` are gone (replaced by
  ``lolka._lolka_voice``); they were never public.

Also in 0.7.0
~~~~~~~~~~~~~

- Opus sources are sent without decoding and re-encoding; PCM sources are encoded once with the parameters
  of ``vc.play()`` (they were ignored before). The system libopus is no longer needed and ``OpusNotLoaded``
  is no longer raised by ``vc.play()``.
- The bot's audio is stereo for listeners, and its speaking indicator works for Opus sources too.
- Nothing is sent while idle, paused or silent, so the speaking indicator goes out then.
- Receiving starts when ``vc.on_receive_track`` is assigned, not on connect (before, every bot received and
  decoded everybody). Tracks of participants already in the channel are handed to the callback on assignment.
- One 20 ms timer per process instead of one per connection; no requests to Google STUN.
- ``vc.stats()`` is new.
- ``lolka.AudioBroadcast`` plays one track in many channels, reading and encoding it only once.
- Python 3.10 or higher is required (it was already so in practice: the voice dependencies need it).

Migrating from discord.py
--------------------------

Already have a discord.py bot? You don't have to rewrite it — just alias the import:

.. code:: py

    import lolka as discord
    from lolka.ext import commands

    # everything below is unmodified discord.py bot code
    intents = discord.Intents.default()
    intents.message_content = True
    bot = commands.Bot(command_prefix='>', intents=intents)

    @bot.command()
    async def ping(ctx):
        await ctx.send('pong')

    bot.run('token')

``import lolka as discord`` covers every ``discord.Whatever`` attribute access in your existing code
(``discord.Client``, ``discord.Intents``, ``discord.Embed``, checks, errors, and so on). The only
lines that actually need editing are explicit submodule imports, since Python resolves those by
real module path rather than by the alias:

- ``import discord`` → ``import lolka as discord``
- ``from discord import X`` → ``from lolka import X``
- ``from discord.ext import commands`` → ``from lolka.ext import commands``
- ``from discord import app_commands`` → ``from lolka import app_commands``

That's it — the rest of your bot's code stays exactly as it is.
