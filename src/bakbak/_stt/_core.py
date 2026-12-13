"""The real-time stream's state, without any I/O (BEHAVIOR.md §12.3 to §12.5).

The asyncio and threaded drivers own the sockets, timers and locks; this core
decides everything else, the same way for both:

- what to write on a connection, in order (``take_outgoing``): the start
  message, then the audio and control messages from the connection's cursor on;
- what a server message means (``on_text``): events, the final point, a
  failure;
- what to do when a connection ends (``on_close``) or fails to open
  (``on_connect_failed``): finish, fail, or reconnect after a delay;
- when to ping (``heartbeat``).

Every position is a byte offset into the audio the caller has given, counted
from the start of the stream across all connections. Audio from the final
point on is kept (``_kept``, which starts at ``_kept_start``), so a new
connection can be sent everything that was not yet final.
"""

from __future__ import annotations

import itertools
import json
import time
from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

from .._constants import STT_REPLAY_LIMIT_SECONDS, WS_HEALTHY_AFTER
from .._exceptions import (
    APIConnectionError,
    APIStatusError,
    BakbakError,
    WebSocketClosedError,
    error_message,
    is_retryable,
    status_error_class,
)
from .._retry import retry_delay
from .._utils import as_mapping, logger
from .models import EndOfTurn, Finalized, Finished, ModelEvent, StreamEvent, Token, Transcript

__all__ = ["Connection", "Decision", "StreamCore", "frame_size"]

# Bytes per sample of each audio format the server accepts (its aliases too).
_SAMPLE_BYTES = {
    "pcm_s16le": 2, "s16le": 2, "pcm_s16": 2,
    "pcm_f32le": 4, "f32le": 4, "pcm_f32": 4,
    "mulaw": 1, "alaw": 1,
}  # fmt: skip
_MARKERS = ("<end>", "<fin>")
_TIME_FIELDS = ("audio_ms", "start_ms", "end_ms")


def frame_size(start: Mapping[str, object]) -> tuple[int, int]:
    """Bytes per frame (all channels of one sample) and samples per second."""
    fmt = start.get("audio_format")
    width = _SAMPLE_BYTES.get(fmt.lower(), 2) if isinstance(fmt, str) else 2
    channels = start.get("num_channels")
    rate = start.get("sample_rate")
    ch = (
        channels
        if isinstance(channels, int) and not isinstance(channels, bool) and channels > 0
        else 1
    )
    sr = rate if isinstance(rate, int) and not isinstance(rate, bool) and rate > 0 else 16000
    return width * ch, sr


@dataclass(eq=False)
class _Mark:
    """A control message at a place in the audio: ``finalize`` or ``end``."""

    id: int
    pos: int
    kind: Literal["finalize", "end"]


@dataclass(eq=False)
class Connection:
    """One WebSocket connection's state."""

    id: int
    transport: Any
    opened_at: float
    base: int  # the stream position its audio starts at
    cursor: int  # the stream position written up to
    start_sent: bool = False
    marks_sent: set[int] = field(default_factory=lambda: set[int]())
    healthy: bool = False
    failure: APIStatusError | None = None
    dead: bool = False
    pings: list[str] = field(default_factory=lambda: list[str]())
    next_ping: int = 1
    ping_out_at: float | None = None
    last_sent: float = 0.0
    last_recv: float = 0.0

    def __repr__(self) -> str:
        return f"<connection {self.id}>"


@dataclass(slots=True, frozen=True)
class Decision:
    """What to do after a connection ended or failed to open."""

    action: Literal["done", "fail", "reconnect"]
    delay: float = 0.0


_DONE = Decision("done")
_FAIL = Decision("fail")


def _int(value: object) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return round(value)
    return None


class StreamCore:
    """The state of one real-time stream (all its connections)."""

    def __init__(
        self,
        start: Mapping[str, object],
        *,
        max_retries: int,
        heartbeat_interval: float | None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.start_wire = json.dumps(start, ensure_ascii=False, separators=(",", ":"))
        self.frame, rate = frame_size(start)
        self.bytes_per_second = rate * self.frame
        # §12.3: at most one second of audio per message, cut at whole frames.
        self.max_message = self.bytes_per_second
        self.replay_limit = STT_REPLAY_LIMIT_SECONDS * self.bytes_per_second
        self.max_retries = max_retries
        self.heartbeat_interval = heartbeat_interval or None
        self.clock = clock

        self.position = 0
        self._kept = bytearray()
        self._kept_start = 0
        self._final_point = 0
        self._marks: list[_Mark] = []
        self._mark_ids = itertools.count(1)

        self.ended = False  # end() was called
        self.finished = False
        self.closed = False  # close() was called
        self.error: BakbakError | None = None
        self.failures = 0
        self.conn: Connection | None = None
        self.connections = 0
        self.reconnects = 0

        self.events: deque[StreamEvent] = deque()
        self._all: list[str] = []
        self._turn: list[str] = []

    # State

    @property
    def over(self) -> bool:
        """Nothing more will happen: finished, failed or closed."""
        return self.finished or self.closed or self.error is not None

    @property
    def transcript(self) -> str:
        return "".join(self._all)

    @property
    def audio_ms(self) -> int:
        """Milliseconds of audio the caller has given."""
        return self.position * 1000 // self.bytes_per_second

    def _check_input(self, what: str) -> None:
        if self.error is not None:
            raise self.error
        if self.closed:
            raise BakbakError(f"{what}: the stream is closed.")
        if self.finished:
            raise BakbakError(f"{what}: the stream has finished.")
        if self.ended:
            raise BakbakError(f"{what}: end() was called, so the stream takes no more audio.")

    # Input from the caller

    def add_audio(self, data: bytes) -> None:
        self._check_input("send()")
        if not data:
            return
        self._kept += data
        self.position += len(data)
        excess = len(self._kept) - self.replay_limit
        if excess > 0:
            # Keep at most the limit (§12.4), cutting at a whole frame.
            start = self._kept_start + excess
            start += -start % self.frame
            del self._kept[: start - self._kept_start]
            self._kept_start = start

    def add_finalize(self) -> None:
        self._check_input("finalize()")
        self._marks.append(_Mark(next(self._mark_ids), self.position, "finalize"))

    def add_end(self) -> bool:
        """Record the end of the audio; False if it was already recorded."""
        if self.ended and self.error is None and not self.closed:
            return False
        self._check_input("end()")
        self.ended = True
        self._marks.append(_Mark(next(self._mark_ids), self.position, "end"))
        return True

    def close(self) -> Connection | None:
        """The caller closed the stream: drop everything. Returns the open
        connection, for the driver to close."""
        self.closed = True
        self.events.clear()
        self._release()
        conn, self.conn = self.conn, None
        return conn

    def _release(self) -> None:
        self._kept = bytearray()
        self._kept_start = self.position
        self._marks.clear()

    # Writing

    def opened(self, transport: Any) -> Connection:
        """A connection opened; it starts with the oldest audio kept."""
        self.connections += 1
        now = self.clock()
        conn = Connection(
            id=self.connections,
            transport=transport,
            opened_at=now,
            base=self._kept_start,
            cursor=self._kept_start,
            last_sent=now,
            last_recv=now,
        )
        self._final_point = self._kept_start
        self.conn = conn
        return conn

    def take_outgoing(self, conn: Connection) -> list[str | bytes]:
        """Everything not yet written on ``conn``, in order."""
        if conn is not self.conn or self.closed:
            return []
        out: list[str | bytes] = []
        if not conn.start_sent:
            out.append(self.start_wire)
            conn.start_sent = True
        if conn.pings:
            out.extend(conn.pings)
            conn.pings.clear()
        if conn.cursor < self._kept_start:  # the cap released audio never written
            conn.cursor = self._kept_start
        for mark in self._marks:
            if mark.id in conn.marks_sent:
                continue
            if mark.pos > conn.cursor:
                self._audio_to(conn, mark.pos, out)
            out.append('{"type":"finalize"}' if mark.kind == "finalize" else "")
            conn.marks_sent.add(mark.id)
        self._audio_to(conn, self.position, out)
        if out:
            conn.last_sent = self.clock()
        return out

    def _audio_to(self, conn: Connection, end: int, out: list[str | bytes]) -> None:
        view = memoryview(self._kept)
        try:
            while conn.cursor < end:
                upto = min(end, conn.cursor + self.max_message)
                out.append(bytes(view[conn.cursor - self._kept_start : upto - self._kept_start]))
                conn.cursor = upto
        finally:
            view.release()

    # Reading

    def on_text(self, conn: Connection, text: str) -> bool:
        """Handle a server message. True when the connection should be closed
        now (an error message arrived)."""
        if conn is not self.conn or self.closed:
            return False
        conn.last_recv = self.clock()
        conn.ping_out_at = None  # any message shows the path works
        try:
            message = as_mapping(json.loads(text))
        except ValueError:
            message = None
        if message is None:
            logger.debug("ignoring a stream message that is not a JSON object")
            return False
        code = _int(message.get("error_code"))
        if code:
            conn.failure = self._stream_error(message, code)
            logger.debug(
                "stream error %s (%s) on connection %d", code, message.get("error_type"), conn.id
            )
            return True
        conn.healthy = True
        offset = conn.base * 1000 / self.bytes_per_second
        kind = message.get("type")
        if isinstance(kind, str):
            if kind != "pong":
                self.events.append(ModelEvent(kind, self._shift_fields(message, offset)))
            return False
        tokens = message.get("tokens")
        final_ms = _int(message.get("final_audio_proc_ms"))
        total_ms = _int(message.get("total_audio_proc_ms"))
        if final_ms is not None:
            self._advance(conn, final_ms)
        final_at = None if final_ms is None else round(final_ms + offset)
        total_at = None if total_ms is None else round(total_ms + offset)
        finished = message.get("finished") is True
        if isinstance(tokens, list):
            self._read_tokens(tokens, offset, final_at, total_at, finished)  # pyright: ignore[reportUnknownArgumentType]
        if finished:
            self.finished = True
            self.events.append(Finished(self.transcript))
            self._release()
        return False

    def _read_tokens(
        self,
        tokens: list[object],
        offset: float,
        final_at: int | None,
        total_at: int | None,
        finished: bool,
    ) -> None:
        run: list[Token] = []

        def flush() -> None:
            if run:
                self.events.append(
                    Transcript(
                        tokens=tuple(run),
                        final="".join(t.text for t in run if t.is_final),
                        partial="".join(t.text for t in run if not t.is_final),
                        final_audio_ms=final_at,
                        total_audio_ms=total_at,
                    )
                )
                run.clear()

        for raw in tokens:
            entry = as_mapping(raw)
            text = entry.get("text") if entry is not None else None
            if entry is None or not isinstance(text, str):
                continue
            if text in _MARKERS:
                flush()
                if text == "<end>":
                    self.events.append(EndOfTurn("".join(self._turn)))
                    self._turn.clear()
                else:
                    self.events.append(Finalized("".join(self._turn)))
                    for mark in self._marks:
                        if mark.kind == "finalize":
                            self._marks.remove(mark)
                            break
                continue
            token = self._token(entry, text, offset)
            run.append(token)
            if token.is_final:
                self._all.append(text)
                self._turn.append(text)
        flush()
        if not tokens and not finished:
            # Only moves the final point, or clears partial words shown before.
            self.events.append(Transcript((), "", "", final_at, total_at))

    @staticmethod
    def _token(entry: Mapping[str, object], text: str, offset: float) -> Token:
        start = _int(entry.get("start_ms"))
        end = _int(entry.get("end_ms"))
        confidence = entry.get("confidence")
        language = entry.get("language")
        return Token(
            text=text,
            is_final=entry.get("is_final") is True,
            start_ms=None if start is None else round(start + offset),
            end_ms=None if end is None else round(end + offset),
            confidence=(
                float(confidence)
                if isinstance(confidence, (int, float)) and not isinstance(confidence, bool)
                else None
            ),
            language=language if isinstance(language, str) else None,
        )

    @staticmethod
    def _shift_fields(message: Mapping[str, object], offset: float) -> dict[str, object]:
        data = dict(message)
        if offset:
            for name in _TIME_FIELDS:
                value = data.get(name)
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    data[name] = round(value + offset)
        return data

    def _advance(self, conn: Connection, final_ms: int) -> None:
        """Move the final point and release the audio before it."""
        point = conn.base + final_ms * self.bytes_per_second // 1000 // self.frame * self.frame
        point = min(point, conn.cursor)
        if point <= self._final_point:
            return
        self._final_point = point
        drop = point - self._kept_start
        if drop > 0:
            del self._kept[:drop]
            self._kept_start = point

    @staticmethod
    def _stream_error(message: Mapping[str, object], code: int) -> APIStatusError:
        kind = message.get("error_type")
        text = message.get("error_message")
        cls = status_error_class(code)
        return cls(
            text if isinstance(text, str) and text.strip() else error_message(None, code),
            status=code,
            error_code=kind if isinstance(kind, str) and kind else None,
            retryable=is_retryable(message, code),
            request_id=None,
            body=dict(message),
        )

    # Connections ending

    def on_close(self, conn: Connection, code: int, reason: str) -> Decision:
        """A connection ended. Decide: done, failed for good, or reconnect."""
        if conn is not self.conn:
            return _DONE  # an old connection; the decision was taken
        self.conn = None
        if self.closed or self.finished or self.error is not None:
            return _DONE
        error: BakbakError
        if conn.failure is not None:
            error = conn.failure
        elif conn.dead:
            error = APIConnectionError(
                "The stream stopped answering: no reply to a heartbeat ping within "
                f"{2 * (self.heartbeat_interval or 0):g} s."
            )
        elif code in (1008, 1009):
            detail = f": {reason}" if reason else ""
            error = WebSocketClosedError(
                f"The server closed the stream with code {code}{detail}.",
                code=code,
                reason=reason,
                retryable=False,
            )
        else:
            error = APIConnectionError(
                f"The connection closed before the stream finished (code {code})."
            )
        healthy = conn.healthy or self.clock() - conn.opened_at >= WS_HEALTHY_AFTER
        return self._after_failure(error, healthy, None)

    def on_connect_failed(self, error: BakbakError, retry_after: str | None) -> Decision:
        """Opening a connection failed."""
        if self.closed or self.error is not None:
            return _DONE
        return self._after_failure(error, False, retry_after)

    def _after_failure(
        self, error: BakbakError, healthy: bool, retry_after: str | None
    ) -> Decision:
        if not getattr(error, "retryable", False):
            self.fail(error)
            return _FAIL
        if healthy:
            self.failures = 0
            self.reconnects += 1
            logger.debug("stream connection lost (%s); reconnecting now", error.message)
            return Decision("reconnect", 0.0)
        self.failures += 1
        if self.failures > self.max_retries:
            self.fail(error)
            return _FAIL
        self.reconnects += 1
        delay = retry_delay(self.failures, retry_after)
        logger.debug(
            "stream connection failed (%s); retry %d in %.2f s", error.message, self.failures, delay
        )
        return Decision("reconnect", delay)

    def fail(self, error: BakbakError) -> None:
        """The stream failed for good."""
        if self.error is None and not self.closed:
            self.error = error
            self._release()

    # Heartbeat (§12.5)

    def heartbeat(self, conn: Connection) -> float | None:
        """Queue a ping on ``conn`` if one is due, or mark it dead. Returns the
        seconds until the next check (``None``: no heartbeat, or nothing to do)."""
        interval = self.heartbeat_interval
        if interval is None or conn is not self.conn or self.closed or conn.dead:
            return None
        now = self.clock()
        if conn.ping_out_at is not None:
            if now - conn.ping_out_at >= 2 * interval:
                conn.dead = True
                return None
            return conn.ping_out_at + 2 * interval - now
        due = min(conn.last_sent, conn.last_recv) + interval
        if now >= due:
            conn.pings.append(f'{{"type":"ping","id":{conn.next_ping}}}')
            conn.next_ping += 1
            conn.ping_out_at = now
            return interval
        return due - now

    def pop_event(self) -> StreamEvent | None:
        return self.events.popleft() if self.events else None
