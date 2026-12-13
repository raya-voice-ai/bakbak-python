"""``TranscriptionStream``: a real-time stream with threads.

A supervisor thread per stream opens connections, reads every message, keeps
the heartbeat (§12.5) between reads, and reconnects when the core says so. The
caller's threads write; one write lock keeps the start message, resent audio
and new audio in order. The core is guarded by one lock, and readers of events
wait on a condition of it.
"""

# The driver is the client's own internals.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import contextlib
import socket
import threading
import time
from collections.abc import Iterable, Iterator
from types import TracebackType
from typing import TYPE_CHECKING

from typing_extensions import Self
from websockets.exceptions import ConnectionClosed
from websockets.sync.client import ClientConnection

from .._constants import STT_STREAM_PATH, WS_CLOSE_TIMEOUT, WS_MAX_MESSAGE_BYTES
from .._exceptions import BakbakError
from .._utils import logger, redact_url, user_agent, websocket_url
from .._ws._common import WEBSOCKET_LOGGER, connect_error, open_failure
from .._ws._sync import _connect
from ._core import Connection, StreamCore
from .models import StreamEvent

if TYPE_CHECKING:
    from .._client import Bakbak

__all__ = ["TranscriptionStream"]

AudioInput = bytes | bytearray | memoryview


def _drop(transport: ClientConnection) -> None:
    """Drop the connection at once: the reader's ``recv`` returns."""
    with contextlib.suppress(OSError):
        transport.socket.shutdown(socket.SHUT_RDWR)


def _close(transport: ClientConnection) -> None:
    try:
        transport.close()
    except Exception:
        logger.debug("closing a stream WebSocket failed", exc_info=True)


class TranscriptionStream:
    """A real-time transcription stream (``client.stt.stream()``).

    Open it with ``with`` (or ``stream.connect()``), send audio with
    ``send()`` from one thread, and read ``events()`` (or iterate the stream)
    in another. ``end()`` says the audio is over; the events go on until
    ``Finished``. If the connection drops, the stream reconnects and sends
    again the audio that was not final yet (BEHAVIOR.md §12.4)::

        with client.stt.stream(language_hints=["hi"]) as stream:
            def feed():
                for chunk in microphone():  # 16 kHz 16-bit mono PCM
                    stream.send(chunk)
                stream.end()

            threading.Thread(target=feed).start()
            for event in stream:
                if event.type == "transcript":
                    print(event.final, end="", flush=True)
    """

    def __init__(
        self,
        client: Bakbak,
        start: dict[str, object],
        *,
        heartbeat_interval: float | None,
    ) -> None:
        self._client = client
        self._core = StreamCore(
            start, max_retries=client.max_retries, heartbeat_interval=heartbeat_interval
        )
        self._url = websocket_url(client.base_url, STT_STREAM_PATH)
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._write_lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._first = False  # the first connection attempt has an outcome

    # Public surface

    @property
    def url(self) -> str:
        """The stream's WebSocket URL."""
        return self._url

    @property
    def connected(self) -> bool:
        """Whether a connection is open right now."""
        return self._core.conn is not None

    @property
    def transcript(self) -> str:
        """All final text so far."""
        with self._lock:
            return self._core.transcript

    @property
    def audio_ms(self) -> int:
        """Milliseconds of audio sent so far (by ``send``)."""
        return self._core.audio_ms

    @property
    def reconnects(self) -> int:
        """How many times the stream opened a new connection after one failed."""
        return self._core.reconnects

    def connect(self) -> Self:
        """Open the WebSocket and send the start message now, so the first
        audio pays no handshake. Optional: ``with`` and the first ``send``
        connect too.

        Raises:
            AuthenticationError: the key was refused.
            APIConnectionError: the API could not be reached, after retries.
        """
        core = self._core
        with self._lock:
            if core.error is not None:
                raise core.error
            if core.closed:
                raise BakbakError("connect(): the stream is closed.")
            self._start()
            while not self._first:
                self._cond.wait()
            if core.connections == 0 and core.error is not None:
                raise core.error
        return self

    def send(self, audio: AudioInput) -> None:
        """Send audio, in the start message's ``audio_format``.

        Any size works: the stream splits it into messages of at most one
        second. While the stream is reconnecting the audio is kept and sent
        once it is back, and this returns at once.

        Raises:
            BakbakError: after ``end()`` or ``close()``.
            APIError: the stream failed (the same error ``events()`` raises).
        """
        data = bytes(audio)
        with self._lock:
            self._core.add_audio(data)
            self._start()
        self._flush()

    def send_stream(self, audio: Iterable[AudioInput], *, end: bool = True) -> None:
        """Send every piece of ``audio`` as it comes, then ``end()`` unless
        ``end=False``."""
        for chunk in audio:
            self.send(chunk)
        if end:
            self.end()

    def finalize(self) -> None:
        """Make everything sent so far final. A ``Finalized`` event answers it."""
        with self._lock:
            self._core.add_finalize()
            self._start()
        self._flush()

    def end(self) -> None:
        """No more audio. The remaining speech is finalised, and the events
        end with ``Finished``."""
        with self._lock:
            if not self._core.add_end():
                return
            self._start()
        self._flush()

    def events(self) -> Iterator[StreamEvent]:
        """The stream's events, in order, until ``Finished``.

        Raises:
            APIError: the stream failed for good, after the events before
                the failure.
        """
        core = self._core
        while True:
            with self._lock:
                while True:
                    event = core.pop_event()
                    if event is not None:
                        break
                    if core.error is not None:
                        raise core.error
                    if core.over:
                        return
                    if self._thread is None:
                        raise BakbakError(
                            "events(): the stream is not open; connect() or send() first."
                        )
                    self._cond.wait()
            yield event

    def __iter__(self) -> Iterator[StreamEvent]:
        return self.events()

    def close(self) -> None:
        """Stop now: close the WebSocket without ending the audio. Events not
        yet read are dropped. Use ``end()`` and read until ``Finished`` to get
        the rest of the transcript instead."""
        with self._lock:
            conn = self._core.close()
            self._first = True
            self._cond.notify_all()
        if conn is not None:
            _close(conn.transport)

    def __enter__(self) -> Self:
        return self.connect()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def __repr__(self) -> str:
        core = self._core
        state = (
            "closed" if core.closed else "finished" if core.finished
            else "failed" if core.error else "open" if core.conn else "not open"
        )  # fmt: skip
        return f"TranscriptionStream({state}, audio_ms={core.audio_ms})"

    # Internals (callers hold self._lock where noted)

    def _start(self) -> None:
        """Start the supervisor, once. Call with the lock held."""
        if self._thread is not None or self._core.over:
            return
        self._thread = threading.Thread(
            target=self._supervise, name="bakbak-stt-stream", daemon=True
        )
        self._thread.start()

    def _open(self) -> ClientConnection:
        started = time.monotonic()
        transport = _connect(
            self._url,
            additional_headers=self._client.websocket_headers(),
            user_agent_header=user_agent(),
            compression=None,
            open_timeout=self._client.timeout.connect,
            close_timeout=WS_CLOSE_TIMEOUT,
            max_size=WS_MAX_MESSAGE_BYTES,
            logger=WEBSOCKET_LOGGER,
        )
        logger.debug(
            "stream connected to %s in %.0f ms",
            redact_url(self._url),
            (time.monotonic() - started) * 1000,
        )
        return transport

    def _supervise(self) -> None:
        core = self._core
        try:
            while True:
                with self._lock:
                    if core.over:
                        break
                try:
                    transport = self._open()
                except Exception as exc:
                    mapped = connect_error(exc)
                    error, retry_after = mapped if mapped is not None else (open_failure(exc), None)
                    with self._lock:
                        decision = core.on_connect_failed(error, retry_after)
                        self._cond.notify_all()
                    if decision.action != "reconnect":
                        break
                    self._client._sleep(decision.delay)
                    continue
                with self._lock:
                    over = core.over
                    conn = None if over else core.opened(transport)
                    self._first = True
                    self._cond.notify_all()
                if conn is None:
                    _close(transport)
                    break
                self._flush()
                code, reason = self._read(conn)
                with self._lock:
                    decision = core.on_close(conn, code, reason)
                    self._cond.notify_all()
                if decision.action != "reconnect":
                    break
                if decision.delay:
                    self._client._sleep(decision.delay)
        except Exception:  # never leave a waiting caller without an outcome
            logger.debug("the stream supervisor failed", exc_info=True)
            with self._lock:
                core.fail(BakbakError("The stream failed unexpectedly; see the debug log."))
        finally:
            with self._lock:
                self._first = True
                self._cond.notify_all()

    def _flush(self) -> None:
        """Write everything the current connection has not been sent yet."""
        with self._write_lock:
            with self._lock:
                conn = self._core.conn
                if conn is None:
                    return
                items = self._core.take_outgoing(conn)
            transport: ClientConnection = conn.transport
            for item in items:
                try:
                    transport.send(item)
                except Exception:
                    # The reader sees the close; the audio is kept and resent.
                    logger.debug("stream send failed on connection %d", conn.id, exc_info=True)
                    _drop(transport)
                    return

    def _read(self, conn: Connection) -> tuple[int, str]:
        core = self._core
        transport: ClientConnection = conn.transport
        try:
            while True:
                with self._lock:
                    wait = core.heartbeat(conn)
                    dead = conn.dead
                    ping = bool(conn.pings)
                if dead:
                    logger.debug("stream connection %d missed its heartbeat; dropping it", conn.id)
                    _drop(transport)
                    break
                if ping:
                    # On its own thread: a send stuck behind a full socket must
                    # not stop this one from reading or noticing a dead peer.
                    threading.Thread(target=self._flush, daemon=True).start()
                try:
                    message = transport.recv(timeout=wait)
                except TimeoutError:
                    continue
                if not isinstance(message, str):
                    continue
                with self._lock:
                    close_now = core.on_text(conn, message)
                    finished = core.finished
                    self._cond.notify_all()
                if close_now or finished:
                    _close(transport)
                    break
        except ConnectionClosed:
            pass
        except Exception:
            logger.debug("stream reader failed on connection %d", conn.id, exc_info=True)
        if transport.close_code is None:
            _close(transport)
        return transport.close_code or 1006, transport.close_reason or ""
