"""Request parameter types and response models.

Request fields keep their wire names (BEHAVIOR.md §2). Enumerations are open:
the known values are listed for editors and type checkers, and any other string
is accepted, so a language added on the server needs no SDK release.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, TypeAlias

from typing_extensions import Required, TypedDict

__all__ = [
    "Container",
    "Encoding",
    "K1Options",
    "Language",
    "Model",
    "OutputFormat",
    "RequestDefaults",
    "STTAudioFormat",
    "STTLanguage",
    "STTModel",
    "SampleRate",
    "SendParams",
    "StreamParams",
    "Style",
    "SynthesisParams",
    "TranscriptionParams",
    "Voice",
]

Language: TypeAlias = (
    Literal[
        "hi", "mr", "te", "kn", "bn", "as", "gu", "ne", "ml", "ta", "pa", "en", "en-in", "en-us"
    ]
    | str
)
"""A language code. ``m1`` voices use ``en`` for English."""

Model: TypeAlias = Literal["standard", "m1"] | str
"""A model. It must match the voice's model; the server defaults to ``standard``."""

Container: TypeAlias = Literal["raw", "wav", "mp3"] | str
"""``raw`` or ``wav`` (whole file only) or ``mp3`` (whole file only)."""

Encoding: TypeAlias = Literal["pcm_f32le", "pcm_s16le", "pcm_mulaw", "pcm_alaw"] | str
"""Sample encoding of ``raw`` and ``wav`` audio. Always mono."""

SampleRate: TypeAlias = Literal[8000, 16000, 22050, 24000] | int
"""Sample rate in Hz. The server default is 24000."""


class OutputFormat(TypedDict, total=False):
    """The audio format to return.

    Without ``output_format`` the whole-file endpoint returns 24 kHz WAV and
    the streams send 24 kHz 32-bit float PCM.
    """

    container: Required[Container]
    encoding: Encoding
    """Required for ``raw`` and ``wav``; leave it out for ``mp3``."""
    sample_rate: SampleRate


class SynthesisParams(TypedDict, total=False):
    """The body of ``tts.generate`` and ``tts.stream``."""

    text: Required[str]
    """1 to 5,000 characters. Hindi must be in Devanagari."""
    voice_id: Required[str]
    """A voice id from ``voices.list()``. A voice belongs to one model."""
    language: Required[Language]
    model: Model
    speed: float
    """0.5 to 1.5; default 1.0. Changes ``standard`` voices only; ``m1`` ignores it."""
    output_format: OutputFormat


class RequestDefaults(TypedDict, total=False):
    """Fields a WebSocket or one of its contexts fills in for every request."""

    voice_id: str
    language: Language
    model: Model
    speed: float
    output_format: OutputFormat


class SendParams(RequestDefaults, total=False):
    """The body of one WebSocket request. Fields left out come from the
    defaults of the context and of the WebSocket."""

    text: Required[str]


# Speech to text (BEHAVIOR.md §12).

STTModel: TypeAlias = Literal["k1"] | str
"""A speech-to-text model. ``k1`` is the one the SDK uses unless told otherwise."""

STTLanguage: TypeAlias = (
    Literal["as", "bn", "en", "gu", "hi", "kn", "ml", "mr", "or", "pa", "ta", "te"] | str
)
"""A language k1 transcribes. Any other is refused with a 422."""

Style: TypeAlias = Literal["formatted", "mixed", "native", "auto"] | str
"""k1's output style. ``formatted`` (the default) has punctuation, digits and
amounts like ₹7,000, and English words in Latin script."""

STTAudioFormat: TypeAlias = Literal["pcm_s16le", "pcm_f32le", "mulaw", "alaw"] | str
"""The encoding of a real-time stream's audio. Telephone audio can be sent as
it is: ``mulaw`` or ``alaw`` at 8000 Hz."""


class TranscriptionParams(TypedDict, total=False):
    """The fields of ``stt.transcribe``, besides the file."""

    model: STTModel
    """``k1`` (the default the SDK sends)."""
    language: STTLanguage
    """The audio's language, if known."""
    style: Style


class K1Options(TypedDict, total=False):
    """The ``k1`` block of a real-time stream's start message. Other keys the
    model accepts may be added as well."""

    style: Style
    events: bool
    """Also send ``speech_start``, ``utterance`` and ``turn`` messages, which
    arrive as ``ModelEvent`` events."""


class StreamParams(TypedDict, total=False):
    """The start message of a real-time stream, in its wire names."""

    model: STTModel
    """``k1`` (the default)."""
    audio_format: STTAudioFormat
    """``pcm_s16le`` (the default), ``pcm_f32le``, ``mulaw`` or ``alaw``."""
    sample_rate: int
    """8000 to 48000 Hz; 16000 by default."""
    num_channels: int
    """1 (the default) or 2, interleaved; two are mixed down."""
    language_hints: list[STTLanguage]
    """Languages you expect. Without hints any language is accepted."""
    language_hints_strict: bool
    """True: only the hinted languages. The server's default is true with one
    hint and false otherwise."""
    enable_endpoint_detection: bool
    """True: an ``EndOfTurn`` event at each end of a turn (k1's turn detector)."""
    max_endpoint_delay_ms: int
    """500 to 3000: the longest wait before an end of turn (default 2000)."""
    k1: K1Options


@dataclass(slots=True)
class Voice:
    """A voice from ``GET /v1/voices``."""

    id: str
    name: str
    language: str
    model: str
