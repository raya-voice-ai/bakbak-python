"""``client.stt``: speech to text with k1, from whole files and in real time."""

# The resources are the client's own internals.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from functools import cached_property
from typing import TYPE_CHECKING

from typing_extensions import Unpack

from .._constants import (
    STT_AUDIO_FORMAT,
    STT_CHANNELS,
    STT_HEARTBEAT_INTERVAL,
    STT_MODEL,
    STT_SAMPLE_RATE,
    TRANSCRIBE_PATH,
)
from .._exceptions import BakbakError
from .._response import RawResponse
from .._stt._async import AsyncTranscriptionStream
from .._stt._multipart import FileInput, encode, read_file
from .._stt._sync import TranscriptionStream
from .._stt.models import Transcription
from .._types import NOT_GIVEN, NotGiven, TimeoutLike
from ..types import StreamParams, TranscriptionParams

if TYPE_CHECKING:
    from .._client import AsyncBakbak, Bakbak

__all__ = ["STT", "AsyncSTT"]

_HEARTBEAT_DOC = """heartbeat_interval: seconds of silence in either direction after
                which the stream pings the server (default 5). The ping keeps a
                quiet stream from being ended by the server's 20 s idle limit,
                and a ping with no answer for twice as long drops the
                connection and reconnects. ``None`` turns it off."""


def _fields(
    params: Mapping[str, object], extra_body: Mapping[str, object] | None
) -> dict[str, object]:
    """The multipart fields in the specified order (§12.2): model, language,
    style, then any extra field."""
    fields: dict[str, object] = {"model": params.get("model") or STT_MODEL}
    for name in ("language", "style"):
        value = params.get(name)
        if value is not None:
            fields[name] = value
    for name, value in params.items():
        if name not in fields and value is not None:
            fields[name] = value
    if extra_body:
        fields.update(extra_body)
    return fields


def _start(
    params: Mapping[str, object], extra_body: Mapping[str, object] | None
) -> dict[str, object]:
    """The start message (§12.3): the caller's fields, plus the four the client
    measures audio in, and never an ``api_key``."""
    start: dict[str, object] = {
        "model": STT_MODEL,
        "audio_format": STT_AUDIO_FORMAT,
        "sample_rate": STT_SAMPLE_RATE,
        "num_channels": STT_CHANNELS,
    }
    start.update({k: v for k, v in params.items() if v is not None})
    if extra_body:
        start.update(extra_body)
    start.pop("api_key", None)
    return start


def _heartbeat(value: float | None) -> float | None:
    if value is None or value == 0:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:  # pyright: ignore[reportUnnecessaryIsInstance]
        raise BakbakError("heartbeat_interval must be a positive number of seconds, or None")
    return float(value)


class STT:
    """Speech to text with k1."""

    def __init__(self, client: Bakbak) -> None:
        self._client = client

    def transcribe(
        self,
        *,
        file: FileInput,
        filename: str | None = None,
        extra_headers: Mapping[str, str] | None = None,
        extra_body: Mapping[str, object] | None = None,
        timeout: TimeoutLike | NotGiven = NOT_GIVEN,
        max_retries: int | NotGiven = NOT_GIVEN,
        **params: Unpack[TranscriptionParams],
    ) -> Transcription:
        """Transcribe a whole file (``POST /transcribe``).

        Args:
            file: WAV or MP3 audio, up to 32 MiB: the bytes, a path, or a file
                object opened in binary mode.
            filename: the name to send with the file; by default the path's
                or file object's name, else ``audio.wav``/``audio.mp3`` by the
                bytes.
            model: ``"k1"`` (the default).
            language: the audio's language, e.g. ``"hi"``, if known.
            style: ``"formatted"`` (the default), ``"mixed"``, ``"native"`` or
                ``"auto"``.
            extra_headers: headers to add to this request.
            extra_body: form fields to add, for anything the SDK does not model.
            timeout: overrides the client's timeout for this call.
            max_retries: overrides the client's ``max_retries`` for this call.

        Returns:
            The transcript, its language, duration and segments, and the
            request id.
        """
        return self.with_raw_response.transcribe(
            file=file,
            filename=filename,
            extra_headers=extra_headers,
            extra_body=extra_body,
            timeout=timeout,
            max_retries=max_retries,
            **params,
        ).parse()

    def stream(
        self,
        *,
        heartbeat_interval: float | None = STT_HEARTBEAT_INTERVAL,
        extra_body: Mapping[str, object] | None = None,
        **params: Unpack[StreamParams],
    ) -> TranscriptionStream:
        """A real-time transcription stream (``/v1/speech-to-text/stream``).

        Nothing is opened until ``connect()``, ``with``, or the first ``send``.

        Args:
            audio_format: ``"pcm_s16le"`` (the default), ``"pcm_f32le"``,
                ``"mulaw"`` or ``"alaw"``.
            sample_rate: 8000 to 48000 Hz (default 16000).
            num_channels: 1 (the default) or 2.
            language_hints: e.g. ``["hi", "en"]``.
            language_hints_strict: only the hinted languages.
            enable_endpoint_detection: an ``EndOfTurn`` event at each end of
                a turn.
            max_endpoint_delay_ms: 500 to 3000.
            k1: k1 options, e.g. ``{"style": "formatted", "events": True}``.
            extra_body: start-message fields the SDK does not model yet.
        """
        heartbeat = _heartbeat(heartbeat_interval)
        return TranscriptionStream(
            self._client, _start(params, extra_body), heartbeat_interval=heartbeat
        )

    @cached_property
    def with_raw_response(self) -> STTWithRawResponse:
        """``transcribe`` returning a ``RawResponse`` with the HTTP response."""
        return STTWithRawResponse(self._client)


STT.stream.__doc__ = (STT.stream.__doc__ or "").replace(
    "            extra_body:", f"            {_HEARTBEAT_DOC}\n            extra_body:", 1
)


class STTWithRawResponse:
    def __init__(self, client: Bakbak) -> None:
        self._client = client

    def transcribe(
        self,
        *,
        file: FileInput,
        filename: str | None = None,
        extra_headers: Mapping[str, str] | None = None,
        extra_body: Mapping[str, object] | None = None,
        timeout: TimeoutLike | NotGiven = NOT_GIVEN,
        max_retries: int | NotGiven = NOT_GIVEN,
        **params: Unpack[TranscriptionParams],
    ) -> RawResponse[Transcription]:
        client = self._client
        data, name = read_file(file, filename)
        body, content_type = encode(data, name, _fields(params, extra_body))
        result, response, retries = client._request(
            "POST",
            TRANSCRIBE_PATH,
            body=body,
            accept="application/json",
            options=client._options(timeout, max_retries, extra_headers),
            handle=client._read_transcription,
            content_type=content_type,
        )
        return RawResponse(response, result, retries)


class AsyncSTT:
    """Speech to text with k1."""

    def __init__(self, client: AsyncBakbak) -> None:
        self._client = client

    async def transcribe(
        self,
        *,
        file: FileInput,
        filename: str | None = None,
        extra_headers: Mapping[str, str] | None = None,
        extra_body: Mapping[str, object] | None = None,
        timeout: TimeoutLike | NotGiven = NOT_GIVEN,
        max_retries: int | NotGiven = NOT_GIVEN,
        **params: Unpack[TranscriptionParams],
    ) -> Transcription:
        """Transcribe a whole file (``POST /transcribe``). Takes the same
        arguments as :meth:`STT.transcribe`; a path is read off the event loop."""
        return (
            await self.with_raw_response.transcribe(
                file=file,
                filename=filename,
                extra_headers=extra_headers,
                extra_body=extra_body,
                timeout=timeout,
                max_retries=max_retries,
                **params,
            )
        ).parse()

    def stream(
        self,
        *,
        heartbeat_interval: float | None = STT_HEARTBEAT_INTERVAL,
        extra_body: Mapping[str, object] | None = None,
        **params: Unpack[StreamParams],
    ) -> AsyncTranscriptionStream:
        """A real-time transcription stream. Takes the same arguments as
        :meth:`STT.stream`. Nothing is opened until ``connect()``,
        ``async with``, or the first ``send``."""
        heartbeat = _heartbeat(heartbeat_interval)
        return AsyncTranscriptionStream(
            self._client, _start(params, extra_body), heartbeat_interval=heartbeat
        )

    @cached_property
    def with_raw_response(self) -> AsyncSTTWithRawResponse:
        """``transcribe`` returning a ``RawResponse`` with the HTTP response."""
        return AsyncSTTWithRawResponse(self._client)


class AsyncSTTWithRawResponse:
    def __init__(self, client: AsyncBakbak) -> None:
        self._client = client

    async def transcribe(
        self,
        *,
        file: FileInput,
        filename: str | None = None,
        extra_headers: Mapping[str, str] | None = None,
        extra_body: Mapping[str, object] | None = None,
        timeout: TimeoutLike | NotGiven = NOT_GIVEN,
        max_retries: int | NotGiven = NOT_GIVEN,
        **params: Unpack[TranscriptionParams],
    ) -> RawResponse[Transcription]:
        client = self._client
        if isinstance(file, (bytes, bytearray, memoryview)):
            data, name = read_file(file, filename)
        else:  # a path or a file object: read off the event loop
            data, name = await asyncio.to_thread(read_file, file, filename)
        body, content_type = encode(data, name, _fields(params, extra_body))
        result, response, retries = await client._request(
            "POST",
            TRANSCRIBE_PATH,
            body=body,
            accept="application/json",
            options=client._options(timeout, max_retries, extra_headers),
            handle=client._read_transcription,
            content_type=content_type,
        )
        return RawResponse(response, result, retries)
