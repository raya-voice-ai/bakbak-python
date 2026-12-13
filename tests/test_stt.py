"""Speech to text beyond the shared scenarios: the core's bookkeeping, the
heartbeat against real sockets, file inputs and the start message."""

# The tests reach into the client and the stream's core.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import io
import json
import threading
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
from conformance_support import MockHTTPServer
from websockets.asyncio.server import ServerConnection
from websockets.exceptions import ConnectionClosed
from ws_server import Server

from bakbak import AsyncBakbak, Bakbak, BakbakError, Transcription
from bakbak._stt._core import StreamCore
from bakbak._stt._multipart import audio_name, content_type_for, encode, read_file
from bakbak.resources.stt import _start
from bakbak.stt import Finished, Segment, Transcript

START = {"model": "k1", "audio_format": "pcm_s16le", "sample_rate": 16000, "num_channels": 1}
FINISHED = json.dumps(
    {"tokens": [], "final_audio_proc_ms": 0, "total_audio_proc_ms": 0, "finished": True}
)


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


# The core


def test_replay_is_capped_at_whole_frames() -> None:
    core = StreamCore(START, max_retries=2, heartbeat_interval=None)
    limit = 30 * 32000
    core.add_audio(b"\x01" * (limit + 3))
    assert len(core._kept) <= limit
    assert core._kept_start % 2 == 0
    assert core._kept_start + len(core._kept) == core.position == limit + 3


def test_frames_follow_the_start_message() -> None:
    core = StreamCore(
        {**START, "audio_format": "pcm_f32le", "sample_rate": 8000, "num_channels": 2},
        max_retries=2,
        heartbeat_interval=None,
    )
    assert core.frame == 8
    assert core.max_message == core.bytes_per_second == 64000


def test_final_point_releases_audio_and_offsets_the_next_connection() -> None:
    core = StreamCore(START, max_retries=2, heartbeat_interval=None)
    conn = core.opened(object())
    core.add_audio(bytes(32000))  # 1 s
    out = core.take_outgoing(conn)
    assert out[0] == json.dumps(START, separators=(",", ":"))
    assert [len(x) for x in out[1:]] == [32000]
    core.on_text(conn, json.dumps({"tokens": [], "final_audio_proc_ms": 250}))
    assert core._kept_start == 8000
    decision = core.on_close(conn, 1006, "")
    assert decision.action == "reconnect"
    assert decision.delay == 0
    conn2 = core.opened(object())
    assert conn2.base == 8000
    assert [len(x) for x in core.take_outgoing(conn2)[1:]] == [24000]
    core.on_text(
        conn2,
        json.dumps({"tokens": [{"text": "a", "start_ms": 10, "end_ms": 20, "is_final": True}]}),
    )
    event = core.pop_event()  # the empty transcript of the first message
    assert isinstance(event, Transcript)
    assert event.tokens == ()
    event = core.pop_event()
    assert isinstance(event, Transcript)
    assert (event.tokens[0].start_ms, event.tokens[0].end_ms) == (260, 270)


def test_heartbeat_pings_when_quiet_and_declares_a_silent_peer_dead() -> None:
    clock = Clock()
    core = StreamCore(START, max_retries=2, heartbeat_interval=5, clock=clock)
    conn = core.opened(object())
    core.take_outgoing(conn)
    assert core.heartbeat(conn) == 5
    clock.now = 5
    assert core.heartbeat(conn) == 5
    assert core.take_outgoing(conn) == ['{"type":"ping","id":1}']
    clock.now = 6
    assert core.heartbeat(conn) == 9  # one ping at a time, answered within 10 s
    assert conn.pings == []
    clock.now = 14.9
    assert core.heartbeat(conn) == pytest.approx(0.1)
    assert not conn.dead
    clock.now = 15
    assert core.heartbeat(conn) is None
    assert conn.dead
    decision = core.on_close(conn, 1006, "")
    assert decision.action == "reconnect"
    assert core.error is None


def test_any_message_answers_a_ping() -> None:
    clock = Clock()
    core = StreamCore(START, max_retries=2, heartbeat_interval=5, clock=clock)
    conn = core.opened(object())
    core.take_outgoing(conn)  # the start message
    clock.now = 5
    core.heartbeat(conn)
    assert core.take_outgoing(conn) == ['{"type":"ping","id":1}']
    clock.now = 6
    core.on_text(conn, '{"type":"pong","id":1}')
    assert conn.ping_out_at is None
    assert core.pop_event() is None  # a pong is not an event
    assert core.heartbeat(conn) == 4  # 5 s after the last message


def test_audio_being_sent_does_not_hold_back_the_ping() -> None:
    clock = Clock()
    core = StreamCore(START, max_retries=2, heartbeat_interval=5, clock=clock)
    conn = core.opened(object())
    for t in range(1, 6):  # audio every second, nothing back
        clock.now = t
        core.add_audio(bytes(640))
        core.take_outgoing(conn)
    assert core.heartbeat(conn) == 5
    assert conn.pings == ['{"type":"ping","id":1}']


def test_unhealthy_failures_back_off_then_fail() -> None:
    clock = Clock()
    core = StreamCore(START, max_retries=1, heartbeat_interval=None, clock=clock)
    conn = core.opened(object())
    first = core.on_close(conn, 1006, "")
    assert first.action == "reconnect"
    assert first.delay > 0
    conn = core.opened(object())
    second = core.on_close(conn, 1006, "")
    assert second.action == "fail"
    assert core.error is not None
    assert getattr(core.error, "retryable", False)


def test_input_after_end_or_close_is_refused() -> None:
    core = StreamCore(START, max_retries=2, heartbeat_interval=None)
    core.add_audio(b"\x00\x00")
    assert core.add_end() is True
    assert core.add_end() is False
    with pytest.raises(BakbakError, match="end"):
        core.add_audio(b"\x00\x00")
    core.close()
    with pytest.raises(BakbakError, match="closed"):
        core.add_finalize()


# The start message


def test_start_message_has_the_defaults_and_never_the_key() -> None:
    start = _start({"language_hints": ["hi"], "sample_rate": 8000}, {"api_key": "x", "new": 1})
    assert start == {
        "model": "k1",
        "audio_format": "pcm_s16le",
        "sample_rate": 8000,
        "num_channels": 1,
        "language_hints": ["hi"],
        "new": 1,
    }


def test_heartbeat_interval_is_checked() -> None:
    client = Bakbak(api_key="k")
    with pytest.raises(BakbakError):
        client.stt.stream(heartbeat_interval=-1)
    assert client.stt.stream(heartbeat_interval=0)._core.heartbeat_interval is None
    assert client.stt.stream(heartbeat_interval=None)._core.heartbeat_interval is None


# Files


WAV = b"RIFF\x24\x00\x00\x00WAVEfmt " + bytes(28)


def test_file_names_and_types() -> None:
    assert audio_name(WAV) == "audio.wav"
    assert audio_name(b"ID3\x04" + bytes(10)) == "audio.mp3"
    assert audio_name(b"\xff\xfb\x90\x00") == "audio.mp3"
    assert audio_name(b"OggS") == "audio"
    assert content_type_for("a.WAV") == "audio/wav"
    assert content_type_for("a.mp3") == "audio/mpeg"
    assert content_type_for("a.ogg") == "application/octet-stream"


def test_read_file_takes_paths_and_binary_files(tmp_path: Path) -> None:
    path = tmp_path / "call.mp3"
    path.write_bytes(b"ID3data")
    assert read_file(path, None) == (b"ID3data", "call.mp3")
    assert read_file(str(path), "other.mp3") == (b"ID3data", "other.mp3")
    with open(path, "rb") as f:
        assert read_file(f, None) == (b"ID3data", "call.mp3")
    assert read_file(io.BytesIO(WAV), None) == (WAV, "audio.wav")
    assert read_file(memoryview(WAV), None) == (WAV, "audio.wav")


def test_read_file_refuses_text_and_empty_files() -> None:
    with pytest.raises(BakbakError, match="binary"):
        read_file(io.StringIO("hello"), None)  # pyright: ignore[reportArgumentType]
    with pytest.raises(BakbakError, match="empty"):
        read_file(b"", None)
    with pytest.raises(BakbakError):
        read_file(123, None)  # pyright: ignore[reportArgumentType]


def test_form_quotes_names() -> None:
    body, content_type = encode(b"abc", 'a"b\r\n.wav', {"model": "k1", "n": 2})
    boundary = content_type.split("boundary=", 1)[1]
    assert body.startswith(f"--{boundary}\r\n".encode())
    assert b'filename="a%22b%0D%0A.wav"' in body
    assert b"Content-Type: audio/wav" in body
    assert body.index(b'name="file"') < body.index(b'name="model"') < body.index(b'name="n"')
    assert body.endswith(f"\r\n--{boundary}--\r\n".encode())


def _exchange(filename: str, content_type: str, sha: str) -> dict[str, Any]:
    return {
        "expect_request": {
            "method": "POST",
            "path": "/transcribe",
            "multipart": {
                "fields": [["model", "k1"]],
                "file": {"filename": filename, "content_type": content_type, "sha256": sha},
            },
        },
        "response": {
            "status": 200,
            "headers": {"content-type": "application/json", "x-request-id": "r1"},
            "json": {"transcript": "hi", "segments": [{"start_ms": 0, "end_ms": 9, "text": "hi"}]},
        },
    }


async def test_transcribe_reads_a_path_off_the_loop(tmp_path: Path) -> None:
    import hashlib

    path = tmp_path / "note.wav"
    path.write_bytes(WAV)
    sha = hashlib.sha256(WAV).hexdigest()
    with MockHTTPServer([_exchange("note.wav", "audio/wav", sha)]) as server:
        async with AsyncBakbak(api_key="k", base_url=server.base_url) as client:
            raw = await client.stt.with_raw_response.transcribe(file=path)
        server.assert_complete()
    result = raw.parse()
    assert raw.status_code == 200
    assert raw.request_id == "r1"
    assert result.segments == [Segment(0, 9, "hi")]
    assert "hi" not in repr(result)  # transcripts stay out of logs


def test_transcription_repr_hides_the_text() -> None:
    result = Transcription("secret", "success", "hi", 10, [], "r", {})
    assert "secret" not in repr(result)


# The heartbeat against real sockets


async def _silent_then_normal(server: Server, ws: ServerConnection, index: int) -> None:
    """Connection 1 reads but never answers; connection 2 answers pings and
    finishes on the end message."""
    try:
        async for message in ws:
            if isinstance(message, bytes):
                continue
            server.received.append((index, json.loads(message) if message else {"end": True}))
            if index == 0:
                continue
            if message == "":
                await ws.send(FINISHED)
            elif json.loads(message).get("type") == "ping":
                await ws.send(json.dumps({"type": "pong", "id": json.loads(message)["id"]}))
    except ConnectionClosed:
        pass


def test_sync_heartbeat_drops_a_silent_connection_and_reconnects() -> None:
    with Server(_silent_then_normal) as server:
        client = Bakbak(api_key="k", base_url=server.base_url)
        with client.stt.stream(heartbeat_interval=0.1) as stream:
            stream.send(bytes(3200))
            deadline = threading.Event()
            while server.connections < 2 and not deadline.wait(0.02):
                pass
            stream.end()
            events = list(stream)
        assert isinstance(events[-1], Finished)
        assert stream.reconnects == 1
        pings = [m for i, m in server.received if i == 0 and m.get("type") == "ping"]
        assert pings[:1] == [{"type": "ping", "id": 1}]


async def test_async_heartbeat_drops_a_silent_connection_and_reconnects() -> None:
    with Server(_silent_then_normal) as server:
        client = AsyncBakbak(api_key="k", base_url=server.base_url)
        async with client.stt.stream(heartbeat_interval=0.1) as stream:
            await stream.send(bytes(3200))
            for _ in range(250):
                if server.connections >= 2:
                    break
                await asyncio.sleep(0.02)
            await stream.end()
            events = [e async for e in stream]
        assert isinstance(events[-1], Finished)
        assert stream.reconnects == 1
        assert server.connections == 2


async def _answers_pings(server: Server, ws: ServerConnection, index: int) -> None:
    await _silent_then_normal(server, ws, index + 1)


async def test_answered_pings_keep_the_connection() -> None:
    with Server(_answers_pings) as server:
        client = AsyncBakbak(api_key="k", base_url=server.base_url)
        async with client.stt.stream(heartbeat_interval=0.05) as stream:
            await asyncio.sleep(0.5)
            await stream.end()
            events = [e async for e in stream]
        assert [e.type for e in events] == ["finished"]
        assert stream.reconnects == 0
        pings = [m for _, m in server.received if m.get("type") == "ping"]
        assert len(pings) >= 3
        assert [p["id"] for p in pings] == list(range(1, len(pings) + 1))


async def test_send_stream_ends_the_audio() -> None:
    async def handler(server: Server, ws: ServerConnection, index: int) -> None:
        total = 0
        async for message in ws:
            if isinstance(message, bytes):
                total += len(message)
            elif message == "":
                server.received.append((index, {"bytes": total}))
                await ws.send(FINISHED)

    async def chunks() -> AsyncIterator[bytes]:
        for _ in range(5):
            yield bytes(640)

    with Server(handler) as server:
        client = AsyncBakbak(api_key="k", base_url=server.base_url)
        stream = client.stt.stream(heartbeat_interval=None)
        await stream.send_stream(chunks())
        events = [e async for e in stream]
        await stream.close()
        assert [e.type for e in events] == ["finished"]
        assert server.received == [(0, {"bytes": 3200})]
        assert stream.audio_ms == 100
