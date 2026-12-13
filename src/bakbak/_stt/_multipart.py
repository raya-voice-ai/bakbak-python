"""The ``/transcribe`` request body (BEHAVIOR.md §12.2).

The body is encoded once, by hand, so a retry sends the same bytes without
reading the file again, and the field order is the one the specification fixes.
"""

from __future__ import annotations

import json
import os
import secrets
from collections.abc import Mapping
from typing import IO, TypeAlias, Union

from .._exceptions import BakbakError

__all__ = ["FileInput", "audio_name", "content_type_for", "encode", "read_file"]

FileInput: TypeAlias = Union[bytes, bytearray, memoryview, str, "os.PathLike[str]", IO[bytes]]
"""Audio to transcribe: the bytes, a path, or a binary file object."""

_TYPES = {".wav": "audio/wav", ".mp3": "audio/mpeg"}


def audio_name(data: bytes) -> str:
    """The filename for bytes given without one: by their first bytes."""
    if data[:4] == b"RIFF" and data[8:12] == b"WAVE":
        return "audio.wav"
    if data[:3] == b"ID3" or (len(data) > 1 and data[0] == 0xFF and data[1] & 0xE0 == 0xE0):
        return "audio.mp3"
    return "audio"


def content_type_for(filename: str) -> str:
    return _TYPES.get(os.path.splitext(filename)[1].lower(), "application/octet-stream")


def read_file(file: FileInput, filename: str | None) -> tuple[bytes, str]:
    """The bytes of ``file`` and the filename to send with them."""
    if isinstance(file, (bytes, bytearray, memoryview)):
        data = bytes(file)
        name = filename
    elif isinstance(file, (str, os.PathLike)):
        path = os.fspath(file)
        with open(path, "rb") as f:
            data = f.read()
        name = filename or os.path.basename(path)
    elif hasattr(file, "read"):
        raw = file.read()  # a text-mode file returns str
        if not isinstance(raw, (bytes, bytearray, memoryview)):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise BakbakError("The file object must be opened in binary mode ('rb').")
        data = bytes(raw)
        own = getattr(file, "name", None)
        name = filename or (os.path.basename(own) if isinstance(own, str) and own else None)
    else:
        raise BakbakError("file must be bytes, a path, or a binary file object.")
    if not data:
        raise BakbakError("The audio file is empty.")
    return data, name or audio_name(data)


def _quote(value: str) -> str:
    # What browsers do with a form field's name or filename (HTML's
    # multipart/form-data encoding): no raw quote or line break.
    return value.replace("\r", "%0D").replace("\n", "%0A").replace('"', "%22")


def _text(value: object) -> str:
    return value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)


def encode(data: bytes, filename: str, fields: Mapping[str, object]) -> tuple[bytes, str]:
    """The multipart body (the file first, then ``fields`` in order) and its
    ``Content-Type``."""
    boundary = f"bakbak-{secrets.token_hex(16)}"
    parts: list[bytes] = [
        (
            f'--{boundary}\r\nContent-Disposition: form-data; name="file"; '
            f'filename="{_quote(filename)}"\r\nContent-Type: {content_type_for(filename)}\r\n\r\n'
        ).encode(),
        data,
        b"\r\n",
    ]
    for name, value in fields.items():
        parts.append(
            f'--{boundary}\r\nContent-Disposition: form-data; name="{_quote(name)}"\r\n\r\n'.encode()
        )
        parts.append(_text(value).encode())
        parts.append(b"\r\n")
    parts.append(f"--{boundary}--\r\n".encode())
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"
