"""Speech to text with k1: the result of ``client.stt.transcribe()`` and the
real-time stream from ``client.stt.stream()``, with its events.

See BEHAVIOR.md §12 for the protocol, reconnects and replay.
"""

from ._stt._async import AsyncTranscriptionStream
from ._stt._sync import TranscriptionStream
from ._stt.models import (
    EndOfTurn,
    Finalized,
    Finished,
    ModelEvent,
    Segment,
    StreamEvent,
    Token,
    Transcript,
    Transcription,
)

__all__ = [
    "AsyncTranscriptionStream",
    "EndOfTurn",
    "Finalized",
    "Finished",
    "ModelEvent",
    "Segment",
    "StreamEvent",
    "Token",
    "Transcript",
    "Transcription",
    "TranscriptionStream",
]
