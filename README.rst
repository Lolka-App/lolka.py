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

Voice works over WebRTC (lolka's voice stack), not Discord's UDP transport.
The required dependencies ship with the base install — nothing extra to add, and the system libopus
is not needed.

What goes on the wire:

- Opus sources (``FFmpegOpusAudio``) are sent as is, without decoding or re-encoding. Packets of several 20 ms frames
  are split into single frames. Single frames of other lengths (10 ms, 40/60 ms SILK) are sent as is too, but the
  speaking indicator may not light up for them.
- PCM sources (``FFmpegPCMAudio``) are encoded to Opus exactly once, with the parameters of ``vc.play()``
  (``application``, ``bitrate``, ``fec``, ``expected_packet_loss``, ``bandwidth``; ``signal_type`` is ignored).
- The stream is stereo, and the speaking indicator of the bot works.
- Encoder errors (and read errors of the source) are not raised from ``vc.play()``: they arrive in ``after(error)``.
- When the bot stops speaking (pause, stop, end of the source) it first sends 100 ms of silence frames, then nothing.
- When nothing is playing, on pause and in digital silence the bot sends no packets at all.
- Receiving is off until you ask for it: assigning ``vc.on_receive_track`` turns it on (it stays on until
  the end of the session). Without it the client does not even create a receiving transport.
- ``vc.stats()`` returns the counters of the outgoing stream (``packets_sent``, ``bytes_sent``, ``underruns``,
  ``late_ticks``, ``bursts``, ``resyncs``, ``silent_skipped``) plus ``receiving`` and ``consumers``.

The API stays discord.py-compatible — ``await channel.connect()`` returns a
``VoiceClient`` that speaks lolka's WebRTC voice under the hood:

.. code:: py

    vc = await channel.connect()
    vc.play(lolka.FFmpegPCMAudio('song.mp3'))

    # receive/record other participants' audio (optional; this is what turns receiving on):
    def on_track(track, user_id, producer_id):
        ...  # track is an aiortc MediaStreamTrack
    vc.on_receive_track = on_track

    ...
    await vc.disconnect()

The track passed to ``on_receive_track`` only delivers frames from the moment it was handed over and
keeps just the latest one, so read it (``await track.recv()`` in a loop until ``MediaStreamError``)
or call ``track.stop()`` if you do not need it. Only audio producers are consumed (video is ignored).
Participants who were already in the channel when you assigned the callback are handed to it right away.

To keep a bot with many rooms light:

- play through ``FFmpegOpusAudio`` (better, ``FFmpegOpusAudio.from_probe``: Opus sources (also Opus in WebM) are then
  copied with ``-c:a copy`` without any re-encoding); ``FFmpegPCMAudio`` costs more, and ``PCMVolumeTransformer``
  costs more still because it scales every sample;
- set the volume in ffmpeg: ``FFmpegOpusAudio(..., options='-af volume=0.5')``;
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

What's new in 0.7.0
-------------------

- Opus sources are sent without decoding and re-encoding; PCM sources are encoded once with the parameters
  of ``vc.play()`` (they were ignored before). The system libopus is no longer needed and ``OpusNotLoaded``
  is no longer raised by ``vc.play()``.
- The bot's audio is stereo for listeners, and its speaking indicator works for Opus sources too.
- Nothing is sent while idle, paused or silent, so the speaking indicator goes out then.
- Receiving starts when ``vc.on_receive_track`` is assigned, not on connect (before, every bot received and
  decoded everybody). Tracks of participants already in the channel are handed to the callback on assignment.
- One 20 ms timer per process instead of one per connection; no requests to Google STUN.
- ``vc.stats()`` is new.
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
