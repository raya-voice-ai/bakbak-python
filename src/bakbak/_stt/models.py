"""Speech-to-text results and real-time events (BEHAVIOR.md §12)."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import ClassVar, Literal, TypeAlias

from typing_extensions import override

__all__ = [
    "EndOfTurn",
    "Finalized",
    "Finished",
    "ModelEvent",
    "Segment",
    "StreamEvent",
    "Token",
    "Transcript",
    "Transcription",
]


@dataclass(slots=True, frozen=True)
class Segment:
    """One utterance of a whole-file transcription."""

    start_ms: int | None
    end_ms: int | None
    text: str
    language: str | None = None


@dataclass(slots=True)
class Transcription:
    """The result of ``client.stt.transcribe()``.

    Attributes:
        transcript: the whole text.
        status: ``"success"``.
        language: the audio's main language.
        duration_ms: the audio's length.
        segments: the text split by utterance.
        request_id: ``X-Request-Id``; quote it to support.
        body: the response as parsed JSON, with any field the SDK does not model.
    """

    transcript: str
    status: str | None
    language: str | None
    duration_ms: int | None
    segments: list[Segment]
    request_id: str | None
    body: Mapping[str, object] = field(repr=False)

    @override
    def __repr__(self) -> str:
        return (
            f"Transcription(chars={len(self.transcript)}, language={self.language!r}, "
            f"duration_ms={self.duration_ms!r}, segments={len(self.segments)}, "
            f"request_id={self.request_id!r})"
        )


@dataclass(slots=True, frozen=True)
class Token:
    """One token of a real-time transcript, in its wire field names.

    ``start_ms`` and ``end_ms`` are on the stream's timeline: milliseconds of
    the audio you sent, from the start of the stream, across reconnects.
    """

    text: str
    is_final: bool
    start_ms: int | None = None
    end_ms: int | None = None
    confidence: float | None = None
    language: str | None = None


@dataclass(slots=True, frozen=True)
class Transcript:
    """A server message with transcript tokens.

    Attributes:
        tokens: the message's tokens (``<end>`` and ``<fin>`` excluded).
        final: the text of its final tokens, joined. Final text never changes:
            append it to your transcript.
        partial: the text of its non-final tokens, joined. It replaces the
            previous partial text, and may change in the next message.
        final_audio_ms: audio up to here is final.
        total_audio_ms: audio processed so far.
    """

    type: ClassVar[Literal["transcript"]] = "transcript"
    tokens: tuple[Token, ...]
    final: str
    partial: str
    final_audio_ms: int | None
    total_audio_ms: int | None


@dataclass(slots=True, frozen=True)
class EndOfTurn:
    """An end of turn (``<end>``, with ``enable_endpoint_detection``).

    Attributes:
        transcript: the final text of the turn that ended.
    """

    type: ClassVar[Literal["end_of_turn"]] = "end_of_turn"
    transcript: str


@dataclass(slots=True, frozen=True)
class Finalized:
    """The answer to ``finalize()`` (``<fin>``): everything sent before it is final.

    Attributes:
        transcript: the final text of the current turn so far (a finalize does
            not end the turn).
    """

    type: ClassVar[Literal["finalized"]] = "finalized"
    transcript: str


@dataclass(slots=True, frozen=True)
class Finished:
    """The last event of a stream that ended normally, after ``end()``.

    Attributes:
        transcript: all final text of the stream.
    """

    type: ClassVar[Literal["finished"]] = "finished"
    transcript: str


@dataclass(slots=True, frozen=True)
class ModelEvent:
    """A message from the model with a ``type`` (with ``k1={"events": True}``:
    ``speech_start``, ``utterance`` and ``turn``).

    Attributes:
        kind: the message's ``type``.
        data: the message, with its ``audio_ms``, ``start_ms`` and ``end_ms``
            on the stream's timeline.
    """

    type: ClassVar[Literal["model_event"]] = "model_event"
    kind: str
    data: Mapping[str, object]


StreamEvent: TypeAlias = Transcript | EndOfTurn | Finalized | Finished | ModelEvent
"""What a real-time stream's ``events()`` yields."""
