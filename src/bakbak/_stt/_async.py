"""``AsyncTranscriptionStream``: a real-time stream for asyncio.

One supervisor task per stream opens connections, reads every message (one
reader per connection, §6.1), and reconnects when the core says so. Writes go
through one lock, so the start message, resent audio and new audio leave in
order. A heartbeat task per connection pings it (§12.5).
"""

# The driver is the client's own internals.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterable, AsyncIterator, Coroutine
from types import TracebackType
from typing import TYPE_CHECKING, Any

from typing_extensions import Self
from websockets.asyncio.client import ClientConnection
from websockets.exceptions import ConnectionClosed

from .._constants import STT_STREAM_PATH, WS_CLOSE_TIMEOUT, WS_MAX_MESSAGE_BYTES
from .._exceptions import BakbakError
from .._utils import logger, redact_url, user_agent, websocket_url
from .._ws._async import _Connect
from .._ws._common import WEBSOCKET_LOGGER, connect_error, open_failure
from ._core import Connection, StreamCore
from .models import StreamEvent

if TYPE_CHECKING:
    from .._client import AsyncBakbak

__all__ = ["AsyncTranscriptionStream"]

AudioInput = bytes | bytearray | memoryview


class AsyncTranscriptionStream:
    """A real-time transcription stream (``client.stt.stream()``).

    Open it with ``async with`` (or ``await stream.connect()``), send audio
    with ``send()`` from one task, and read ``events()`` (or iterate the
    stream) in another. ``end()`` says the audio is over; the events go on
    until ``Finished``. If the connection drops, the stream reconnects and
    sends again the audio that was not final yet, so no speech is lost and the
    events stay on one timeline (BEHAVIOR.md §12.4)::

        async with client.stt.stream(language_hints=["hi"]) as stream:
            async def feed():
                async for chunk in microphone():  # 16 kHz 16-bit mono PCM
                    await stream.send(chunk)
                await stream.end()

            task = asyncio.create_task(feed())
            async for event in stream:
                if event.type == "transcript":
                    print(event.final, end="", flush=True)
            await task
    """

    def __init__(
        self,
        client: AsyncBakbak,
        start: dict[str, object],
        *,
        heartbeat_interval: float | None,
    ) -> None:
        self._client = client
        self._core = StreamCore(
            start, max_retries=client.max_retries, heartbeat_interval=heartbeat_interval
        )
        self._url = websocket_url(client.base_url, STT_STREAM_PATH)
        self._supervisor: asyncio.Task[None] | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._write_lock: asyncio.Lock | None = None
        self._wake: asyncio.Event | None = None
        self._first: asyncio.Event | None = None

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
        return self._core.transcript

    @property
    def audio_ms(self) -> int:
        """Milliseconds of audio sent so far (by ``send``)."""
        return self._core.audio_ms

    @property
    def reconnects(self) -> int:
        """How many times the stream opened a new connection after one failed."""
        return self._core.reconnects

    async def connect(self) -> Self:
        """Open the WebSocket and send the start message now, so the first
        audio pays no handshake. Optional: ``async with`` and the first
        ``send`` connect too.

        Raises:
            AuthenticationError: the key was refused.
            APIConnectionError: the API could not be reached, after retries.
        """
        core = self._core
        if core.error is not None:
            raise core.error
        if core.closed:
            raise BakbakError("connect(): the stream is closed.")
        self._start()
        if self._first is not None:
            await self._first.wait()
        if core.connections == 0 and core.error is not None:
            raise core.error
        return self

    async def send(self, audio: AudioInput) -> None:
        """Send audio, in the start message's ``audio_format``.

        Any size works: the stream splits it into messages of at most one
        second. While the stream is reconnecting the audio is kept and sent
        once it is back, and this returns at once.

        Raises:
            BakbakError: after ``end()`` or ``close()``.
            APIError: the stream failed (the same error ``events()`` raises).
        """
        self._core.add_audio(bytes(audio))
        self._start()
        await self._flush()

    async def send_stream(self, audio: AsyncIterable[AudioInput], *, end: bool = True) -> None:
        """Send every piece of ``audio`` as it arrives, then ``end()`` unless
        ``end=False``."""
        async for chunk in audio:
            await self.send(chunk)
        if end:
            await self.end()

    async def finalize(self) -> None:
        """Make everything sent so far final. A ``Finalized`` event answers it."""
        self._core.add_finalize()
        self._start()
        await self._flush()

    async def end(self) -> None:
        """No more audio. The remaining speech is finalised, and the events
        end with ``Finished``."""
        if self._core.add_end():
            self._start()
            await self._flush()

    async def events(self) -> AsyncIterator[StreamEvent]:
        """The stream's events, in order, until ``Finished``.

        Raises:
            APIError: the stream failed for good, after the events before
                the failure.
        """
        core = self._core
        while True:
            event = core.pop_event()
            if event is not None:
                yield event
                continue
            if core.error is not None:
                raise core.error
            if core.over:
                return
            if self._supervisor is None:
                raise BakbakError("events(): the stream is not open; connect() or send() first.")
            wake = self._event()
            wake.clear()
            if not core.events and not core.over:
                await wake.wait()

    def __aiter__(self) -> AsyncIterator[StreamEvent]:
        return self.events()

    async def close(self) -> None:
        """Stop now: close the WebSocket without ending the audio. Events not
        yet read are dropped. Use ``end()`` and read until ``Finished`` to get
        the rest of the transcript instead."""
        conn = self._core.close()
        self._notify()
        if self._first is not None:
            self._first.set()
        if conn is not None:
            await self._close_transport(conn.transport)
        supervisor, self._supervisor = self._supervisor, None
        tasks = [t for t in (supervisor, *self._tasks) if t is not None and not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def __aenter__(self) -> Self:
        return await self.connect()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    def __repr__(self) -> str:
        core = self._core
        state = (
            "closed" if core.closed else "finished" if core.finished
            else "failed" if core.error else "open" if core.conn else "not open"
        )  # fmt: skip
        return f"AsyncTranscriptionStream({state}, audio_ms={core.audio_ms})"

    # Internals

    def _event(self) -> asyncio.Event:
        if self._wake is None:
            self._wake = asyncio.Event()
        return self._wake

    def _notify(self) -> None:
        if self._wake is not None:
            self._wake.set()

    def _start(self) -> None:
        if self._supervisor is not None or self._core.over:
            return
        loop = asyncio.get_running_loop()
        self._write_lock = asyncio.Lock()
        self._first = asyncio.Event()
        self._event()
        self._supervisor = loop.create_task(self._supervise())

    def _spawn(self, coro: Coroutine[Any, Any, None]) -> None:
        task = asyncio.get_running_loop().create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _open(self) -> ClientConnection:
        started = time.monotonic()
        transport = await _Connect(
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

    async def _supervise(self) -> None:
        core = self._core
        try:
            while not core.over:
                try:
                    transport = await self._open()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    mapped = connect_error(exc)
                    error, retry_after = mapped if mapped is not None else (open_failure(exc), None)
                    decision = core.on_connect_failed(error, retry_after)
                    self._notify()
                    if decision.action != "reconnect":
                        break
                    await self._client._sleep(decision.delay)
                    continue
                if core.over:
                    await self._close_transport(transport)
                    break
                conn = core.opened(transport)
                if self._first is not None:
                    self._first.set()
                await self._flush()
                beat = None
                if core.heartbeat_interval is not None:
                    beat = asyncio.get_running_loop().create_task(self._heartbeat(conn))
                try:
                    code, reason = await self._read(conn)
                finally:
                    if beat is not None:
                        beat.cancel()
                decision = core.on_close(conn, code, reason)
                self._notify()
                if decision.action != "reconnect":
                    break
                if decision.delay:
                    await self._client._sleep(decision.delay)
        except asyncio.CancelledError:
            raise
        except Exception:  # never leave a waiting caller without an outcome
            logger.debug("the stream supervisor failed", exc_info=True)
            core.fail(BakbakError("The stream failed unexpectedly; see the debug log."))
        finally:
            if self._first is not None:
                self._first.set()
            self._notify()

    async def _flush(self) -> None:
        """Write everything the current connection has not been sent yet."""
        lock = self._write_lock
        if lock is None:
            return
        async with lock:
            conn = self._core.conn
            if conn is None:
                return
            transport: ClientConnection = conn.transport
            for item in self._core.take_outgoing(conn):
                try:
                    await transport.send(item)
                except Exception:
                    # The reader sees the close; the audio is kept and resent.
                    logger.debug("stream send failed on connection %d", conn.id, exc_info=True)
                    transport.transport.abort()
                    return

    async def _read(self, conn: Connection) -> tuple[int, str]:
        core = self._core
        transport: ClientConnection = conn.transport
        try:
            async for message in transport:
                if not isinstance(message, str):
                    continue
                close_now = core.on_text(conn, message)
                self._notify()
                if close_now or core.finished:
                    # An error message (the server closes next) or the last
                    # message: close now rather than wait for the server.
                    await self._close_transport(transport)
                    break
        except ConnectionClosed:
            pass
        except Exception:
            logger.debug("stream reader failed on connection %d", conn.id, exc_info=True)
        if transport.close_code is None:
            await self._close_transport(transport)
        return transport.close_code or 1006, transport.close_reason or ""

    async def _heartbeat(self, conn: Connection) -> None:
        core = self._core
        while True:
            wait = core.heartbeat(conn)
            if conn.dead:
                logger.debug("stream connection %d missed its heartbeat; dropping it", conn.id)
                conn.transport.transport.abort()
                return
            if conn.pings:
                # Not awaited: a send stuck behind a full socket must not stop
                # this task from noticing that the connection is dead.
                self._spawn(self._flush())
            if wait is None:
                return
            await asyncio.sleep(wait)

    async def _close_transport(self, transport: ClientConnection) -> None:
        """Close within about a second, even if the peer never answers."""
        try:
            await asyncio.wait_for(transport.close(), WS_CLOSE_TIMEOUT + 0.25)
        except Exception:
            logger.debug("closing a stream WebSocket failed; aborting it", exc_info=True)
            transport.transport.abort()
