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

import os
import threading
import subprocess
import warnings
import audioop
import asyncio
import logging
import shlex
import time
import json
import sys
import re
import io

from typing import Any, Callable, Generic, IO, Optional, TYPE_CHECKING, Tuple, TypeVar, Union

from .enums import SpeakingState
from .errors import ClientException, FFmpegProcessError
from .opus import Encoder as OpusEncoder, OPUS_SILENCE
from .oggparse import OggStream
from .utils import MISSING

if TYPE_CHECKING:
    from typing_extensions import Self

    from .voice_client import VoiceClient
    from ._lolka_voice import FeedPlayer


AT = TypeVar('AT', bound='AudioSource')

_log = logging.getLogger(__name__)

__all__ = (
    'AudioSource',
    'PCMAudio',
    'FFmpegAudio',
    'FFmpegPCMAudio',
    'FFmpegOpusAudio',
    'PCMVolumeTransformer',
    'AudioBroadcast',
)

CREATE_NO_WINDOW: int
BELOW_NORMAL_PRIORITY_CLASS: int

if sys.platform != 'win32':
    CREATE_NO_WINDOW = 0
    BELOW_NORMAL_PRIORITY_CLASS = 0
else:
    CREATE_NO_WINDOW = 0x08000000
    BELOW_NORMAL_PRIORITY_CLASS = 0x00004000


class AudioSource:
    """Represents an audio stream.

    The audio stream can be Opus encoded or not, however if the audio stream
    is not Opus encoded then the audio format must be 16-bit 48KHz stereo PCM.

    .. warning::

        The audio source reads are done in a separate thread.
    """

    def read(self) -> bytes:
        """Reads 20ms worth of audio.

        Subclasses must implement this.

        If the audio is complete, then returning an empty
        :term:`py:bytes-like object` to signal this is the way to do so.

        If :meth:`~AudioSource.is_opus` method returns ``True``, then it must return
        20ms worth of Opus encoded audio. Otherwise, it must be 20ms
        worth of 16-bit 48KHz stereo PCM, which is about 3,840 bytes
        per frame (20ms worth of audio).

        Returns
        --------
        :class:`bytes`
            A bytes like object that represents the PCM or Opus data.
        """
        raise NotImplementedError

    def is_opus(self) -> bool:
        """Checks if the audio source is already encoded in Opus."""
        return False

    def cleanup(self) -> None:
        """Called when clean-up is needed to be done.

        Useful for clearing buffer data or processes after
        it is done playing audio.
        """
        pass

    def __del__(self) -> None:
        self.cleanup()


class PCMAudio(AudioSource):
    """Represents raw 16-bit 48KHz stereo PCM audio source.

    Attributes
    -----------
    stream: :term:`py:file object`
        A file-like object that reads byte data representing raw PCM.
    """

    def __init__(self, stream: io.BufferedIOBase) -> None:
        self.stream: io.BufferedIOBase = stream

    def read(self) -> bytes:
        ret = self.stream.read(OpusEncoder.FRAME_SIZE)
        if len(ret) != OpusEncoder.FRAME_SIZE:
            return b''
        return ret


class _PrefixedStream:
    """``raw`` first, then the rest of ``stream``: the bytes the core took from the pipe before it let go of it."""

    def __init__(self, raw: bytes, stream: IO[bytes]) -> None:
        self._raw = raw
        self._stream = stream

    def read(self, size: int = -1) -> bytes:
        raw = self._raw
        if not raw:
            return self._stream.read(size)
        if size < 0:
            self._raw = b''
            return raw + self._stream.read()
        if size <= len(raw):
            self._raw = raw[size:]
            return raw[:size]
        self._raw = b''
        return raw + self._stream.read(size - len(raw))

    def close(self) -> None:
        self._stream.close()


# ffmpeg runs below the bot's priority: with few cores it must not take time from packet sending
FFMPEG_NICE = 10


def _lower_priority(process: subprocess.Popen) -> None:
    pid = process.pid
    try:
        nice = min(19, os.getpriority(os.PRIO_PROCESS, 0) + FFMPEG_NICE)
        os.setpriority(os.PRIO_PROCESS, pid, nice)
    except (OSError, AttributeError) as exc:
        _log.debug('ffmpeg priority not lowered: %s', exc)
        return
    # on Linux nice is per thread: threads ffmpeg already started keep the old value
    try:
        tids = os.listdir(f'/proc/{pid}/task')
    except OSError:
        return
    for tid in tids:
        try:
            os.setpriority(os.PRIO_PROCESS, int(tid), nice)
        except (OSError, ValueError):
            pass


class FFmpegAudio(AudioSource):
    """Represents an FFmpeg (or AVConv) based AudioSource.

    User created AudioSources using FFmpeg differently from how :class:`FFmpegPCMAudio` and
    :class:`FFmpegOpusAudio` work should subclass this.

    .. versionadded:: 1.3
    """

    BLOCKSIZE: int = io.DEFAULT_BUFFER_SIZE

    def __init__(
        self,
        source: Union[str, io.BufferedIOBase],
        *,
        executable: str = 'ffmpeg',
        args: Any,
        **subprocess_kwargs: Any,
    ):
        piping_stdin = subprocess_kwargs.get('stdin') == subprocess.PIPE
        if piping_stdin and isinstance(source, str):
            raise TypeError("parameter conflict: 'source' parameter cannot be a string when piping to stdin")

        stderr: Optional[IO[bytes]] = subprocess_kwargs.pop('stderr', None)

        if stderr == subprocess.PIPE:
            warnings.warn('Passing subprocess.PIPE does nothing', DeprecationWarning, stacklevel=3)
            stderr = None

        piping_stderr = False
        if stderr is not None:
            try:
                stderr.fileno()
            except Exception:
                piping_stderr = True

        args = [executable, *args]
        kwargs = {'stdout': subprocess.PIPE, 'stderr': subprocess.PIPE if piping_stderr else stderr}
        kwargs.update(subprocess_kwargs)

        # Ensure attribute is assigned even in the case of errors
        self._process: subprocess.Popen = MISSING
        self._process = self._spawn_process(args, **kwargs)
        self._stdout: IO[bytes] = self._process.stdout  # type: ignore # process stdout is explicitly set
        self._stdin: Optional[IO[bytes]] = None
        self._stderr: Optional[IO[bytes]] = None
        self._pipe_writer_thread: Optional[threading.Thread] = None
        self._pipe_reader_thread: Optional[threading.Thread] = None
        self._current_error: Optional[Exception] = None
        self._stopped: bool = False
        self._py_read: bool = False

        if piping_stdin:
            n = f'popen-stdin-writer:pid-{self._process.pid}'
            self._stdin = self._process.stdin
            self._pipe_writer_thread = threading.Thread(target=self._pipe_writer, args=(source,), daemon=True, name=n)
            self._pipe_writer_thread.start()

        if piping_stderr:
            n = f'popen-stderr-reader:pid-{self._process.pid}'
            self._stderr = self._process.stderr
            self._pipe_reader_thread = threading.Thread(target=self._pipe_reader, args=(stderr,), daemon=True, name=n)
            self._pipe_reader_thread.start()

    def _spawn_process(self, args: Any, **subprocess_kwargs: Any) -> subprocess.Popen:
        _log.debug('Spawning ffmpeg process with command: %s', args)
        process = None
        try:
            process = subprocess.Popen(
                args, creationflags=CREATE_NO_WINDOW | BELOW_NORMAL_PRIORITY_CLASS, **subprocess_kwargs
            )
        except FileNotFoundError:
            executable = args.partition(' ')[0] if isinstance(args, str) else args[0]
            raise ClientException(executable + ' was not found.') from None
        except subprocess.SubprocessError as exc:
            raise ClientException(f'Popen failed: {exc.__class__.__name__}: {exc}') from exc
        else:
            _lower_priority(process)
            return process

    def _check_process_returncode(self) -> None:
        """Set _current_error if FFmpeg exited with a non-zero code."""
        if self._process is MISSING:
            return

        ret = self._process.poll()
        if ret is None:
            return  # still running

        if self._stopped:
            return  # intentionally stopped

        if ret != 0 and self._current_error is None:
            # Only set error once, on first detection
            # read stderr if available
            stderr_text = None
            if self._stderr:
                try:
                    stderr_text = self._stderr.read(8192).decode(errors='ignore')
                except Exception:
                    stderr_text = '<failed to read stderr>'

            stderr_info = stderr_text if stderr_text else '<no stderr>'
            self._current_error = FFmpegProcessError(f'FFmpeg exited with code {ret}. Stderr: {stderr_info}')

    def _native_pipe_ok(self) -> bool:
        """Whether the core may read ffmpeg stdout itself: nobody has read it from Python and it has a descriptor."""
        if self._py_read or self._process is MISSING:
            return False
        try:
            self._stdout.fileno()
        except Exception:
            return False
        return True

    def _lolka_native_finished(self, timeout: float) -> None:
        """Called by the voice core after it has read the pipe to the end: wait for the ffmpeg exit code."""
        proc = self._process
        if proc is MISSING:
            return
        try:
            proc.wait(timeout)
        except subprocess.TimeoutExpired:
            return
        self._check_process_returncode()

    def _lolka_native_detached(self, raw: bytes, partial: bytes) -> None:
        """The core stopped reading the pipe but the source goes on: Python reads the rest.

        ``raw`` is what the core has already taken from the pipe and not parsed, it goes first.
        ``partial`` is the beginning of an unfinished Ogg packet.
        """
        self._py_read = True
        if self._process is MISSING:
            return
        self._stdout = _PrefixedStream(raw, self._stdout)  # type: ignore # a read()-only wrapper

    def _kill_process(self) -> None:
        # check if FFmpeg process failed
        self._check_process_returncode()

        # this function gets called in __del__ so instance attributes might not even exist
        proc = getattr(self, '_process', MISSING)
        # Only proceed if proc is a subprocess.Popen instance
        if proc is MISSING:
            return

        pid = getattr(proc, 'pid', 'unknown')
        _log.debug('Preparing to terminate ffmpeg process %s.', pid)

        try:
            proc.kill()
        except Exception:
            _log.exception('Ignoring error attempting to kill ffmpeg process %s', pid)

        try:
            still_running = proc.poll() is None
        except Exception:
            _log.exception('Error checking poll() on ffmpeg process %s', pid)
            still_running = False

        if still_running:
            _log.info('ffmpeg process %s has not terminated. Waiting to terminate...', pid)
            try:
                proc.communicate()
            except Exception:
                pass
            _log.info(
                'ffmpeg process %s should have terminated with a return code of %s.',
                pid,
                getattr(proc, 'returncode', 'unknown'),
            )
        else:
            _log.info(
                'ffmpeg process %s successfully terminated with return code of %s.',
                pid,
                getattr(proc, 'returncode', 'unknown'),
            )

    def _pipe_writer(self, source: io.BufferedIOBase) -> None:
        while self._process:
            data = source.read(self.BLOCKSIZE)
            if not data:
                if self._stdin is not None:
                    self._stdin.close()
                return
            try:
                if self._stdin is not None:
                    self._stdin.write(data)
            except Exception:
                _log.debug('Write error for %s, this is probably not a problem', self, exc_info=True)
                # at this point the source data is either exhausted or the process is fubar
                self._process.terminate()
                return

    def _pipe_reader(self, dest: IO[bytes]) -> None:
        while self._process:
            if self._stderr is None:
                return
            try:
                data: bytes = self._stderr.read(self.BLOCKSIZE)
            except Exception:
                _log.debug('Read error for %s, this is probably not a problem', self, exc_info=True)
                return
            if data is None:
                return
            try:
                dest.write(data)
            except Exception:
                _log.exception('Write error for %s', self)
                self._stderr.close()
                return

    def cleanup(self) -> None:
        self._stopped = True
        self._kill_process()
        self._process = self._stdout = self._stdin = self._stderr = MISSING


class FFmpegPCMAudio(FFmpegAudio):
    """An audio source from FFmpeg (or AVConv).

    This launches a sub-process to a specific input file given.

    .. warning::

        You must have the ffmpeg or avconv executable in your path environment
        variable in order for this to work.

    Parameters
    ------------
    source: Union[:class:`str`, :class:`io.BufferedIOBase`]
        The input that ffmpeg will take and convert to PCM bytes.
        If ``pipe`` is ``True`` then this is a file-like object that is
        passed to the stdin of ffmpeg.
    executable: :class:`str`
        The executable name (and path) to use. Defaults to ``ffmpeg``.

        .. warning::

            Since this class spawns a subprocess, care should be taken to not
            pass in an arbitrary executable name when using this parameter.

    pipe: :class:`bool`
        If ``True``, denotes that ``source`` parameter will be passed
        to the stdin of ffmpeg. Defaults to ``False``.
    stderr: Optional[:term:`py:file object`]
        A file-like object to pass to the Popen constructor.
    before_options: Optional[:class:`str`]
        Extra command line arguments to pass to ffmpeg before the ``-i`` flag.
    options: Optional[:class:`str`]
        Extra command line arguments to pass to ffmpeg after the ``-i`` flag.

    Raises
    --------
    ClientException
        The subprocess failed to be created.
    """

    def __init__(
        self,
        source: Union[str, io.BufferedIOBase],
        *,
        executable: str = 'ffmpeg',
        pipe: bool = False,
        stderr: Optional[IO[bytes]] = None,
        before_options: Optional[str] = None,
        options: Optional[str] = None,
    ) -> None:
        args = []
        subprocess_kwargs = {'stdin': subprocess.PIPE if pipe else subprocess.DEVNULL, 'stderr': stderr}

        if isinstance(before_options, str):
            args.extend(shlex.split(before_options))

        args.append('-i')
        args.append('-' if pipe else source)

        # fmt: off
        args.extend(('-f', 's16le',
                     '-ar', '48000',
                     '-ac', '2',
                     '-loglevel', 'warning',
                     '-blocksize', str(self.BLOCKSIZE)))
        # fmt: on

        if isinstance(options, str):
            args.extend(shlex.split(options))

        args.append('pipe:1')

        super().__init__(source, executable=executable, args=args, **subprocess_kwargs)

    def _lolka_native_input(self) -> Any:
        if type(self).read is not FFmpegPCMAudio.read or not self._native_pipe_ok():
            return None
        from ._lolka_voice.native import PCM_S16LE, NativeInput

        return NativeInput(self._stdout, PCM_S16LE, origin=self)

    def read(self) -> bytes:
        self._py_read = True
        ret = self._stdout.read(OpusEncoder.FRAME_SIZE)
        if len(ret) != OpusEncoder.FRAME_SIZE:
            # Check for FFmpeg process failure when read returns incomplete data
            self._check_process_returncode()
            return b''
        return ret

    def is_opus(self) -> bool:
        return False


class FFmpegOpusAudio(FFmpegAudio):
    """An audio source from FFmpeg (or AVConv).

    This launches a sub-process to a specific input file given.  However, rather than
    producing PCM packets like :class:`FFmpegPCMAudio` does that need to be encoded to
    Opus, this class produces Opus packets, skipping the encoding step done by the library.

    Alternatively, instead of instantiating this class directly, you can use
    :meth:`FFmpegOpusAudio.from_probe` to probe for bitrate and codec information.  This
    can be used to opportunistically skip pointless re-encoding of existing Opus audio data
    for a boost in performance at the cost of a short initial delay to gather the information.
    The same can be achieved by passing ``copy`` to the ``codec`` parameter, but only if you
    know that the input source is Opus encoded beforehand.

    .. versionadded:: 1.3

    .. warning::

        You must have the ffmpeg or avconv executable in your path environment
        variable in order for this to work.

    Parameters
    ------------
    source: Union[:class:`str`, :class:`io.BufferedIOBase`]
        The input that ffmpeg will take and convert to Opus bytes.
        If ``pipe`` is ``True`` then this is a file-like object that is
        passed to the stdin of ffmpeg.
    bitrate: :class:`int`
        The bitrate in kbps to encode the output to.  Defaults to ``128``.
    codec: Optional[:class:`str`]
        The codec to use to encode the audio data.  Normally this would be
        just ``libopus``, but is used by :meth:`FFmpegOpusAudio.from_probe` to
        opportunistically skip pointlessly re-encoding Opus audio data by passing
        ``copy`` as the codec value.  Any values other than ``copy``, ``opus``, or
        ``libopus`` will be considered ``libopus``.  Defaults to ``libopus``.

        .. warning::

            Do not provide this parameter unless you are certain that the audio input is
            already Opus encoded.  For typical use :meth:`FFmpegOpusAudio.from_probe`
            should be used to determine the proper value for this parameter.

    executable: :class:`str`
        The executable name (and path) to use. Defaults to ``ffmpeg``.

        .. warning::

            Since this class spawns a subprocess, care should be taken to not
            pass in an arbitrary executable name when using this parameter.

    pipe: :class:`bool`
        If ``True``, denotes that ``source`` parameter will be passed
        to the stdin of ffmpeg. Defaults to ``False``.
    stderr: Optional[:term:`py:file object`]
        A file-like object to pass to the Popen constructor.
    before_options: Optional[:class:`str`]
        Extra command line arguments to pass to ffmpeg before the ``-i`` flag.
    options: Optional[:class:`str`]
        Extra command line arguments to pass to ffmpeg after the ``-i`` flag.

    Raises
    --------
    ClientException
        The subprocess failed to be created.
    """

    def __init__(
        self,
        source: Union[str, io.BufferedIOBase],
        *,
        bitrate: Optional[int] = None,
        codec: Optional[str] = None,
        executable: str = 'ffmpeg',
        pipe: bool = False,
        stderr: Optional[IO[bytes]] = None,
        before_options: Optional[str] = None,
        options: Optional[str] = None,
    ) -> None:
        args = []
        subprocess_kwargs = {'stdin': subprocess.PIPE if pipe else subprocess.DEVNULL, 'stderr': stderr}

        if isinstance(before_options, str):
            args.extend(shlex.split(before_options))

        args.append('-i')
        args.append('-' if pipe else source)

        codec = 'copy' if codec in ('opus', 'libopus', 'copy') else 'libopus'
        bitrate = bitrate if bitrate is not None else 128

        # fmt: off
        args.extend(('-map_metadata', '-1',
                     '-f', 'opus',
                     '-c:a', codec,
                     '-ar', '48000',
                     '-ac', '2',
                     '-b:a', f'{bitrate}k',
                     '-loglevel', 'warning',
                     '-fec', 'true',
                     '-packet_loss', '15',
                     '-blocksize', str(self.BLOCKSIZE)))
        # fmt: on

        if isinstance(options, str):
            args.extend(shlex.split(options))

        args.append('pipe:1')

        super().__init__(source, executable=executable, args=args, **subprocess_kwargs)
        self._packet_iter = OggStream(self._stdout).iter_packets()

    @classmethod
    async def from_probe(
        cls,
        source: str,
        *,
        method: Optional[Union[str, Callable[[str, str], Tuple[Optional[str], Optional[int]]]]] = None,
        **kwargs: Any,
    ) -> Self:
        """|coro|

        A factory method that creates a :class:`FFmpegOpusAudio` after probing
        the input source for audio codec and bitrate information.

        Examples
        ----------

        Use this function to create an :class:`FFmpegOpusAudio` instance instead of the constructor: ::

            source = await lolka.FFmpegOpusAudio.from_probe("song.webm")
            voice_client.play(source)

        If you are on Windows and don't have ffprobe installed, use the ``fallback`` method
        to probe using ffmpeg instead: ::

            source = await lolka.FFmpegOpusAudio.from_probe("song.webm", method='fallback')
            voice_client.play(source)

        Using a custom method of determining codec and bitrate: ::

            def custom_probe(source, executable):
                # some analysis code here
                return codec, bitrate

            source = await lolka.FFmpegOpusAudio.from_probe("song.webm", method=custom_probe)
            voice_client.play(source)

        Parameters
        ------------
        source
            Identical to the ``source`` parameter for the constructor.
        method: Optional[Union[:class:`str`, Callable[:class:`str`, :class:`str`]]]
            The probing method used to determine bitrate and codec information. As a string, valid
            values are ``native`` to use ffprobe (or avprobe) and ``fallback`` to use ffmpeg
            (or avconv).  As a callable, it must take two string arguments, ``source`` and
            ``executable``.  Both parameters are the same values passed to this factory function.
            ``executable`` will default to ``ffmpeg`` if not provided as a keyword argument.
        kwargs
            The remaining parameters to be passed to the :class:`FFmpegOpusAudio` constructor,
            excluding ``bitrate`` and ``codec``.

        Raises
        --------
        AttributeError
            Invalid probe method, must be ``'native'`` or ``'fallback'``.
        TypeError
            Invalid value for ``probe`` parameter, must be :class:`str` or a callable.

        Returns
        --------
        :class:`FFmpegOpusAudio`
            An instance of this class.
        """

        executable = kwargs.get('executable')
        codec, bitrate = await cls.probe(source, method=method, executable=executable)
        return cls(source, bitrate=bitrate, codec=codec, **kwargs)

    @classmethod
    async def probe(
        cls,
        source: str,
        *,
        method: Optional[Union[str, Callable[[str, str], Tuple[Optional[str], Optional[int]]]]] = None,
        executable: Optional[str] = None,
    ) -> Tuple[Optional[str], Optional[int]]:
        """|coro|

        Probes the input source for bitrate and codec information.

        Parameters
        ------------
        source
            Identical to the ``source`` parameter for :class:`FFmpegOpusAudio`.
        method
            Identical to the ``method`` parameter for :meth:`FFmpegOpusAudio.from_probe`.
        executable: :class:`str`
            Identical to the ``executable`` parameter for :class:`FFmpegOpusAudio`.

        Raises
        --------
        AttributeError
            Invalid probe method, must be ``'native'`` or ``'fallback'``.
        TypeError
            Invalid value for ``probe`` parameter, must be :class:`str` or a callable.

        Returns
        ---------
        Optional[Tuple[Optional[:class:`str`], :class:`int`]]
            A 2-tuple with the codec and bitrate of the input source.
        """

        method = method or 'native'
        executable = executable or 'ffmpeg'
        probefunc = fallback = None

        if isinstance(method, str):
            probefunc = getattr(cls, '_probe_codec_' + method, None)
            if probefunc is None:
                raise AttributeError(f'Invalid probe method {method!r}')

            if probefunc is cls._probe_codec_native:
                fallback = cls._probe_codec_fallback

        elif callable(method):
            probefunc = method
            fallback = cls._probe_codec_fallback
        else:
            raise TypeError(f"Expected str or callable for parameter 'probe', not '{method.__class__.__name__}'")

        codec = bitrate = None
        loop = asyncio.get_running_loop()
        try:
            codec, bitrate = await loop.run_in_executor(None, lambda: probefunc(source, executable))
        except (KeyboardInterrupt, SystemExit):
            raise
        except BaseException:
            if not fallback:
                _log.exception("Probe '%s' using '%s' failed", method, executable)
                return None, None

            _log.exception("Probe '%s' using '%s' failed, trying fallback", method, executable)
            try:
                codec, bitrate = await loop.run_in_executor(None, lambda: fallback(source, executable))
            except (KeyboardInterrupt, SystemExit):
                raise
            except BaseException:
                _log.exception("Fallback probe using '%s' failed", executable)
            else:
                _log.debug('Fallback probe found codec=%s, bitrate=%s', codec, bitrate)
        else:
            _log.debug('Probe found codec=%s, bitrate=%s', codec, bitrate)

        return codec, bitrate

    @staticmethod
    def _probe_codec_native(source, executable: str = 'ffmpeg') -> Tuple[Optional[str], Optional[int]]:
        exe = executable[:2] + 'probe' if executable in ('ffmpeg', 'avconv') else executable
        args = [exe, '-v', 'quiet', '-print_format', 'json', '-show_streams', '-select_streams', 'a:0', source]
        output = subprocess.check_output(args, timeout=20)
        codec = bitrate = None

        if output:
            data = json.loads(output)
            streamdata = data['streams'][0]

            codec = streamdata.get('codec_name')
            bitrate = int(streamdata.get('bit_rate', 0))
            bitrate = max(round(bitrate / 1000), 512)

        return codec, bitrate

    @staticmethod
    def _probe_codec_fallback(source, executable: str = 'ffmpeg') -> Tuple[Optional[str], Optional[int]]:
        args = [executable, '-hide_banner', '-i', source]
        proc = subprocess.Popen(args, creationflags=CREATE_NO_WINDOW, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        out, _ = proc.communicate(timeout=20)
        output = out.decode('utf8')
        codec = bitrate = None

        codec_match = re.search(r'Stream #0.*?Audio: (\w+)', output)
        if codec_match:
            codec = codec_match.group(1)

        br_match = re.search(r'(\d+) [kK]b/s', output)
        if br_match:
            bitrate = max(int(br_match.group(1)), 512)

        return codec, bitrate

    def _lolka_native_input(self) -> Any:
        if type(self).read is not FFmpegOpusAudio.read or not self._native_pipe_ok():
            return None
        from ._lolka_voice.native import OGG_OPUS, NativeInput

        return NativeInput(self._stdout, OGG_OPUS, origin=self)

    def _lolka_native_detached(self, raw: bytes, partial: bytes) -> None:
        super()._lolka_native_detached(raw, partial)
        if self._process is not MISSING:
            self._packet_iter = OggStream(self._stdout).iter_packets(partial)

    def read(self) -> bytes:
        self._py_read = True
        data = next(self._packet_iter, b'')
        if not data:
            # Check for FFmpeg process failure when read returns empty
            self._check_process_returncode()
        return data

    def is_opus(self) -> bool:
        return True


class PCMVolumeTransformer(AudioSource, Generic[AT]):
    """Transforms a previous :class:`AudioSource` to have volume controls.

    This does not work on audio sources that have :meth:`AudioSource.is_opus`
    set to ``True``.

    Parameters
    ------------
    original: :class:`AudioSource`
        The original AudioSource to transform.
    volume: :class:`float`
        The initial volume to set it to.
        See :attr:`volume` for more info.

    Raises
    -------
    TypeError
        Not an audio source.
    ClientException
        The audio source is opus encoded.
    """

    def __init__(self, original: AT, volume: float = 1.0):
        if not isinstance(original, AudioSource):
            raise TypeError(f'expected AudioSource not {original.__class__.__name__}.')

        if original.is_opus():
            raise ClientException('AudioSource must not be Opus encoded.')

        self.original: AT = original
        self._native_input: Any = None
        self.volume = volume

    @property
    def volume(self) -> float:
        """Retrieves or sets the volume as a floating point percentage (e.g. ``1.0`` for 100%)."""
        return self._volume

    @volume.setter
    def volume(self, value: float) -> None:
        self._volume = max(value, 0.0)
        native_input = self._native_input
        if native_input is not None:
            native_input.set_gain(self._volume)

    def _lolka_native_input(self) -> Any:
        # only a plain FFmpegPCMAudio under the transformer: nested transformers and other sources read in Python
        original = self.original
        if type(self).read is not PCMVolumeTransformer.read or not isinstance(original, FFmpegPCMAudio):
            return None
        native_input = original._lolka_native_input()
        if native_input is None:
            return None
        native_input.set_gain(self._volume)
        self._native_input = native_input
        return native_input

    def _lolka_native_finished(self, timeout: float) -> None:
        finished = getattr(self.original, '_lolka_native_finished', None)
        if finished is not None:
            finished(timeout)
        self._current_error = getattr(self.original, '_current_error', None)

    def cleanup(self) -> None:
        self.original.cleanup()

    def read(self) -> bytes:
        ret = self.original.read()
        return audioop.mul(ret, 2, min(self._volume, 2.0))


class AudioPlayer(threading.Thread):
    DELAY: float = OpusEncoder.FRAME_LENGTH / 1000.0

    def __init__(
        self,
        source: AudioSource,
        client: VoiceClient,
        *,
        after: Optional[Callable[[Optional[Exception]], Any]] = None,
    ) -> None:
        super().__init__(daemon=True, name=f'audio-player:{id(self):#x}')
        self.source: AudioSource = source
        self.client: VoiceClient = client
        self.after: Optional[Callable[[Optional[Exception]], Any]] = after

        self._end: threading.Event = threading.Event()
        self._resumed: threading.Event = threading.Event()
        self._resumed.set()  # we are not paused
        self._current_error: Optional[Exception] = None
        self._lock: threading.Lock = threading.Lock()

        if after is not None and not callable(after):
            raise TypeError('Expected a callable for the "after" parameter.')

    def _do_run(self) -> None:
        self.loops = 0
        self._start = time.perf_counter()

        # getattr lookup speed ups
        client = self.client
        play_audio = client.send_audio_packet
        self._speak(SpeakingState.voice)

        while not self._end.is_set():
            # are we paused?
            if not self._resumed.is_set():
                self.send_silence()
                # wait until we aren't
                self._resumed.wait()
                continue

            data = self.source.read()

            if not data:
                # Check if the source has an error (e.g., from FFmpegAudio process failure)
                if self._current_error is None:
                    source_error = getattr(self.source, '_current_error', None)
                    if source_error:
                        self._current_error = source_error
                self.stop()
                break

            # are we disconnected from voice?
            if not client.is_connected():
                _log.debug('Not connected, waiting for %ss...', client.timeout)
                # wait until we are connected, but not forever
                connected = client.wait_until_connected(client.timeout)
                if self._end.is_set() or not connected:
                    _log.debug('Aborting playback')
                    return
                _log.debug('Reconnected, resuming playback')
                self._speak(SpeakingState.voice)
                # reset our internal data
                self.loops = 0
                self._start = time.perf_counter()

            play_audio(data, encode=not self.source.is_opus())
            self.loops += 1
            next_time = self._start + self.DELAY * self.loops
            delay = max(0, self.DELAY + (next_time - time.perf_counter()))
            time.sleep(delay)

        if client.is_connected():
            self.send_silence()

    def run(self) -> None:
        try:
            self._do_run()
        except Exception as exc:
            self._current_error = exc
            self.stop()
        finally:
            self._call_after()
            self.source.cleanup()

    def _call_after(self) -> None:
        error = self._current_error

        if self.after is not None:
            try:
                self.after(error)
            except Exception as exc:
                exc.__context__ = error
                _log.exception('Calling the after function failed.', exc_info=exc)
        elif error:
            _log.exception('Exception in voice thread %s', self.name, exc_info=error)

    def stop(self) -> None:
        self._end.set()
        self._resumed.set()
        self._speak(SpeakingState.none)

    def pause(self, *, update_speaking: bool = True) -> None:
        self._resumed.clear()
        if update_speaking:
            self._speak(SpeakingState.none)

    def resume(self, *, update_speaking: bool = True) -> None:
        self.loops: int = 0
        self._start: float = time.perf_counter()
        self._resumed.set()
        if update_speaking:
            self._speak(SpeakingState.voice)

    def is_playing(self) -> bool:
        return self._resumed.is_set() and not self._end.is_set()

    def is_paused(self) -> bool:
        return not self._end.is_set() and not self._resumed.is_set()

    def set_source(self, source: AudioSource) -> None:
        with self._lock:
            self.pause(update_speaking=False)
            self.source = source
            self.resume(update_speaking=False)

    def _speak(self, speaking: SpeakingState) -> None:
        try:
            asyncio.run_coroutine_threadsafe(self.client.ws.speak(speaking), self.client.client.loop)
        except Exception:
            _log.exception('Speaking call in player failed')

    def send_silence(self, count: int = 5) -> None:
        try:
            for n in range(count):
                self.client.send_audio_packet(OPUS_SILENCE, encode=False)
        except Exception:
            # Any possible error (probably a socket error) is so inconsequential it's not even worth logging
            pass


class AudioBroadcast:
    """One audio stream played in many voice channels at once.

    The source is read and encoded only once, however many channels play it. Use it
    when a bot plays the same thing in several channels (a radio, a music bot):

    .. code-block:: python3

        radio = lolka.AudioBroadcast(no_subscriber='play')
        radio.play(lolka.FFmpegOpusAudio(url), after=on_track_end)

        vc = await channel.connect()
        vc.play(radio, after=on_leave)   # the channel plays the broadcast from the current place
        vc.pause(); vc.resume()          # only this channel
        vc.stop()                        # takes only this channel out of the broadcast

        radio.pause(); radio.resume(); radio.stop()   # in all channels at once

    The methods mirror :class:`VoiceClient`: :meth:`play`, :meth:`stop`, :meth:`pause`,
    :meth:`resume`, :meth:`is_playing`, :meth:`is_paused` and :attr:`source`. They may be called from any
    thread, including from ``after``.

    Every channel plays the broadcast from the place it is at right now: a channel that joins in
    the middle of a track hears it from there, and a channel that was paused with :meth:`VoiceClient.pause`
    continues from the current place after :meth:`VoiceClient.resume`. A channel that cannot keep up
    skips ahead, the others are not affected. When a track ends, the channels stay subscribed:
    the next :meth:`play` goes to all of them.

    A broadcast lives inside one process; its channels may belong to different event loops. Volume
    and encoder settings are shared by all channels.

    Parameters
    -----------
    source: Optional[:class:`AudioSource`]
        If given, it is started right away, as ``play(source, after=after)`` would do.
    after: Optional[Callable[[Optional[:class:`Exception`]], Any]]
        The ``after`` for ``source``.
    no_subscriber: :class:`str`
        What to do while no channel is listening: ``'pause'`` (the default) pauses the broadcast
        until a channel starts listening, so a queue of files does not move on while nobody hears it;
        ``'play'`` keeps reading the source, so a channel that joins hears the live stream and not what
        was read half an hour ago.

    Raises
    -------
    ValueError
        ``no_subscriber`` is neither ``'pause'`` nor ``'play'``.
    """

    def __init__(
        self,
        source: Optional[AudioSource] = None,
        *,
        after: Optional[Callable[[Optional[Exception]], Any]] = None,
        no_subscriber: str = 'pause',
    ) -> None:
        if no_subscriber not in ('pause', 'play'):
            raise ValueError(f"no_subscriber must be 'pause' or 'play', not {no_subscriber!r}")
        self._no_subscriber: str = no_subscriber
        self._station: Optional[FeedPlayer] = None
        self._station_lock = threading.Lock()
        self._clients: list[VoiceClient] = []
        if source is not None:
            self.play(source, after=after)

    def _get_station(self) -> FeedPlayer:
        with self._station_lock:
            if self._station is None:
                try:
                    from ._lolka_voice import FeedPlayer
                except ImportError as exc:
                    raise RuntimeError(f'voice is not available: {exc} (reinstall "lolka.py")') from exc
                self._station = FeedPlayer(self._no_subscriber)
            return self._station

    def _add_client(self, client: VoiceClient) -> None:
        with self._station_lock:
            if client not in self._clients:
                self._clients.append(client)

    def _forget_client(self, client: VoiceClient) -> None:
        with self._station_lock:
            try:
                self._clients.remove(client)
            except ValueError:
                pass

    @property
    def no_subscriber(self) -> str:
        """:class:`str`: What the broadcast does while no channel is listening, ``'pause'`` or ``'play'``."""
        return self._no_subscriber

    def play(
        self,
        source: AudioSource,
        *,
        after: Optional[Callable[[Optional[Exception]], Any]] = None,
        application: str = 'audio',
        bitrate: int = 128,
        fec: bool = True,
        expected_packet_loss: float = 0.15,
        bandwidth: str = 'full',
        signal_type: str = 'auto',
    ) -> None:
        """Plays an :class:`AudioSource` in all channels of the broadcast.

        It works like :meth:`VoiceClient.play`: ``after`` is called once, after the source has been
        exhausted, stopped or an error occurred, in a separate thread, *after* ``source.cleanup()``.
        It may call :meth:`play` again to start the next track. The encoder parameters apply to
        PCM based sources, which are encoded to Opus once for all channels.

        Parameters
        -----------
        source: :class:`AudioSource`
            The audio source we're reading from.
        after: Callable[[Optional[:class:`Exception`]], Any]
            The finalizer that is called after the stream is exhausted.

        Raises
        -------
        ClientException
            Already playing audio.
        TypeError
            Source is not a :class:`AudioSource` or after is not a callable.
        """
        if not isinstance(source, AudioSource):
            raise TypeError(f'source must be an AudioSource not {source.__class__.__name__}')
        if after is not None and not callable(after):
            raise TypeError(f'after must be a callable not {after.__class__.__name__}')

        def _after(exc: Optional[Exception]) -> None:
            if after is not None:
                after(exc)
            elif exc is not None:
                _log.error('Error while playing audio', exc_info=exc)

        station = self._get_station()
        started = station.play_if_idle(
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
        if not started:
            raise ClientException('Already playing audio.')

    def stop(self) -> None:
        """Stops the current source in all channels. Its ``after`` callback is called.

        The channels stay subscribed, so the next :meth:`play` goes to all of them.
        """
        station = self._station
        if station is not None:
            station.stop_source()

    def pause(self) -> None:
        """Pauses the broadcast in all channels at once. Use :meth:`VoiceClient.pause` to pause one channel."""
        station = self._station
        if station is not None:
            station.pause()

    def resume(self) -> None:
        """Resumes the broadcast from the place it was paused at."""
        station = self._station
        if station is not None:
            station.resume()

    def is_playing(self) -> bool:
        """Indicates if there is a source and the broadcast is not paused.

        A broadcast that waits for the first listener (``no_subscriber='pause'``) still counts as playing.
        """
        station = self._station
        return station is not None and station.is_playing

    def is_paused(self) -> bool:
        """Indicates if the broadcast has a source, but it is paused with :meth:`pause`."""
        station = self._station
        return station is not None and station.is_paused

    @property
    def source(self) -> Optional[AudioSource]:
        """Optional[:class:`AudioSource`]: The audio source being played, if playing.

        This property can also be used to change the audio source currently being played, like
        :attr:`VoiceClient.source`: the previous source is *not* cleaned up (the new one usually wraps it,
        e.g. ``radio.source = PCMVolumeTransformer(radio.source)``); the ``after`` callback, the paused state
        and the subscribed channels are kept.
        """
        station = self._station
        return station.source if station is not None else None

    @source.setter
    def source(self, value: AudioSource) -> None:
        if not isinstance(value, AudioSource):
            raise TypeError(f'expected AudioSource not {value.__class__.__name__}.')
        station = self._station
        if station is None or station.source is None:
            raise ValueError('Not playing anything.')
        station.replace_source(value)

    @property
    def voice_clients(self) -> list[VoiceClient]:
        """List[:class:`VoiceClient`]: The voice clients (channels) subscribed to the broadcast."""
        with self._station_lock:
            self._clients = [client for client in self._clients if client.broadcast is self]
            return list(self._clients)

    def stats(self) -> dict:
        """Counters of the broadcast.

        Returns
        --------
        :class:`dict`
            ``status`` (``'idle'``, ``'buffering'``, ``'playing'``, ``'paused'`` or ``'autopaused'``),
            ``subscribers``, ``active_subscribers`` (channels that are playing it now),
            ``frames_published``, ``underruns``, ``resyncs`` and ``queued_frames``.
        """
        station = self._station
        if station is None:
            return {
                'status': 'idle',
                'subscribers': 0,
                'active_subscribers': 0,
                'frames_published': 0,
                'underruns': 0,
                'resyncs': 0,
                'queued_frames': 0,
            }
        data = station.stats()
        return {
            'status': data['status'],
            'subscribers': data['subscribers'],
            'active_subscribers': data['playable'],
            'frames_published': data['frames_published'],
            'underruns': data['underruns'],
            'resyncs': data['resyncs'],
            'queued_frames': data['queued_frames'],
        }
