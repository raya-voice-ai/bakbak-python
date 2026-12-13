"""Every ``conformance/stt`` scenario, against real local servers, for both
the sync and the async client."""

# The tests reach into the client to record its waits.
# pyright: reportPrivateUsage=false

from __future__ import annotations

import base64
import dataclasses
from typing import Any

import pytest
from conformance_support import (
    MockHTTPServer,
    MockSTTServer,
    check_error,
    check_sleeps,
    load_scenarios,
    stt_pattern,
)

from bakbak import AsyncBakbak, Bakbak, BakbakError, Transcription
from bakbak.stt import StreamEvent

SCENARIOS = load_scenarios("stt")
TRANSCRIBE = [s for s in SCENARIOS if s["kind"] == "transcribe"]
STREAM = [s for s in SCENARIOS if s["kind"] == "stream"]


def _ids(scenarios: list[dict[str, Any]]) -> list[str]:
    return [s["id"] for s in scenarios]


# Whole files


def _transcribe_args(call: dict[str, Any]) -> dict[str, Any]:
    args: dict[str, Any] = {"file": base64.b64decode(call["file"]["base64"]), **call["params"]}
    if "filename" in call["file"]:
        args["filename"] = call["file"]["filename"]
    return args


def _check_transcription(
    scenario: dict[str, Any],
    result: Transcription | None,
    error: BaseException | None,
    sleeps: list[float],
) -> None:
    expect = scenario["expect"]
    if "error" in expect:
        assert result is None, f"expected {expect['error']['class']}, got {result!r}"
        check_error(expect["error"], error)
    else:
        assert error is None, f"unexpected error: {error!r}"
        assert result is not None
        actual = {
            "transcript": result.transcript,
            "status": result.status,
            "language": result.language,
            "duration_ms": result.duration_ms,
            "segments": [
                {k: v for k, v in dataclasses.asdict(s).items() if v is not None}
                for s in result.segments
            ],
            "request_id": result.request_id,
        }
        for key, value in expect["result"].items():
            assert actual[key] == value, f"{key}: {actual[key]!r} != {value!r}"
    check_sleeps(expect.get("sleeps", []), sleeps)


@pytest.mark.parametrize("scenario", TRANSCRIBE, ids=_ids(TRANSCRIBE))
def test_transcribe_sync(scenario: dict[str, Any]) -> None:
    sleeps: list[float] = []
    with MockHTTPServer(scenario["exchanges"]) as server:
        client = Bakbak(api_key="test-key", base_url=server.base_url, max_retries=2)
        client._sleep = sleeps.append
        result: Transcription | None = None
        error: BaseException | None = None
        try:
            result = client.stt.transcribe(**_transcribe_args(scenario["call"]))
        except BakbakError as exc:
            error = exc
        finally:
            client.close()
        server.assert_complete()
    _check_transcription(scenario, result, error, sleeps)


@pytest.mark.parametrize("scenario", TRANSCRIBE, ids=_ids(TRANSCRIBE))
async def test_transcribe_async(scenario: dict[str, Any]) -> None:
    sleeps: list[float] = []

    async def record(seconds: float) -> None:
        sleeps.append(seconds)

    with MockHTTPServer(scenario["exchanges"]) as server:
        client = AsyncBakbak(api_key="test-key", base_url=server.base_url, max_retries=2)
        client._sleep = record
        result: Transcription | None = None
        error: BaseException | None = None
        try:
            result = await client.stt.transcribe(**_transcribe_args(scenario["call"]))
        except BakbakError as exc:
            error = exc
        finally:
            await client.close()
        server.assert_complete()
    _check_transcription(scenario, result, error, sleeps)


# Real-time streams


def _drop_none(value: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in value.items() if v is not None}


def _event_dict(event: StreamEvent) -> dict[str, Any]:
    data: dict[str, Any] = {"type": event.type}
    for f in dataclasses.fields(event):
        data[f.name] = getattr(event, f.name)
    if "tokens" in data:
        data["tokens"] = [_drop_none(dataclasses.asdict(t)) for t in data["tokens"]]
    if "data" in data:
        data["data"] = dict(data["data"])
    return data


def _check_stream(
    scenario: dict[str, Any],
    events: list[StreamEvent],
    transcript: str,
    error: BaseException | None,
    connect_error: BaseException | None,
    sleeps: list[float],
    connections: int,
) -> None:
    expect = scenario["expect"]
    actual = [_event_dict(e) for e in events]
    expected_events = expect.get("events", [])
    assert len(actual) == len(expected_events), (
        f"events {[e['type'] for e in actual]}, expected "
        f"{[e['type'] for e in expected_events]}: {actual!r}"
    )
    for n, (got, want) in enumerate(zip(actual, expected_events, strict=True)):
        for key, value in want.items():
            assert key in got, f"event {n + 1}: no {key!r} in {got!r}"
            if key == "tokens":
                value = [_drop_none(t) for t in value]
            assert got[key] == value, f"event {n + 1}: {key} is {got[key]!r}, expected {value!r}"
    if "transcript" in expect:
        assert transcript == expect["transcript"], f"transcript {transcript!r}"
    if "connect_error" in expect:
        check_error(expect["connect_error"], connect_error)
    else:
        assert connect_error is None, f"connect raised {connect_error!r}"
    if "error" in expect:
        check_error(expect["error"], error)
    elif "connect_error" not in expect:
        assert error is None, f"unexpected error: {error!r}"
    if "connections" in expect:
        assert connections == expect["connections"], (
            f"{connections} connections, expected {expect['connections']}"
        )
    check_sleeps(expect.get("sleeps", []), sleeps)


def _max_retries(scenario: dict[str, Any]) -> int:
    return int(scenario.get("options", {}).get("max_retries", 2))


@pytest.mark.parametrize("scenario", STREAM, ids=_ids(STREAM))
def test_stream_sync(scenario: dict[str, Any]) -> None:
    sleeps: list[float] = []
    events: list[StreamEvent] = []
    error: BaseException | None = None
    connect_error: BaseException | None = None
    with MockSTTServer(scenario["connections"]) as server:
        client = Bakbak(
            api_key="test-key", base_url=server.base_url, max_retries=_max_retries(scenario)
        )
        client._sleep = sleeps.append
        stream = client.stt.stream(heartbeat_interval=None, **scenario["params"])
        reader = stream.events()
        position = 0
        try:
            for op in scenario["client"]:
                kind = op["op"]
                if kind == "connect":
                    try:
                        stream.connect()
                    except BakbakError as exc:
                        connect_error = exc
                        break
                elif kind == "send_audio":
                    total, chunk = op["bytes"], op.get("chunk") or op["bytes"]
                    end = position + total
                    while position < end:
                        n = min(chunk, end - position)
                        stream.send(stt_pattern(position, n))
                        position += n
                elif kind == "finalize":
                    stream.finalize()
                elif kind == "end":
                    stream.end()
                elif kind == "close":
                    stream.close()
                else:
                    assert kind == "wait_event", kind
                    seen = 0
                    while seen < op.get("count", 1):
                        event = next(reader, None)
                        if event is None:
                            break
                        events.append(event)
                        seen += event.type == op["type"]
        except BakbakError as exc:
            error = exc
        try:
            for event in reader:
                events.append(event)
        except BakbakError as exc:
            error = error or exc
        if connect_error is not None and error is connect_error:
            error = None
        transcript = stream.transcript
        stream.close()
        client.close()
        server.assert_complete(None)
        connections = server.accepted
    _check_stream(scenario, events, transcript, error, connect_error, sleeps, connections)


@pytest.mark.parametrize("scenario", STREAM, ids=_ids(STREAM))
async def test_stream_async(scenario: dict[str, Any]) -> None:
    sleeps: list[float] = []
    events: list[StreamEvent] = []
    error: BaseException | None = None
    connect_error: BaseException | None = None

    async def record(seconds: float) -> None:
        sleeps.append(seconds)

    with MockSTTServer(scenario["connections"]) as server:
        client = AsyncBakbak(
            api_key="test-key", base_url=server.base_url, max_retries=_max_retries(scenario)
        )
        client._sleep = record
        stream = client.stt.stream(heartbeat_interval=None, **scenario["params"])
        reader = stream.events()
        position = 0
        try:
            for op in scenario["client"]:
                kind = op["op"]
                if kind == "connect":
                    try:
                        await stream.connect()
                    except BakbakError as exc:
                        connect_error = exc
                        break
                elif kind == "send_audio":
                    total, chunk = op["bytes"], op.get("chunk") or op["bytes"]
                    end = position + total
                    while position < end:
                        n = min(chunk, end - position)
                        await stream.send(stt_pattern(position, n))
                        position += n
                elif kind == "finalize":
                    await stream.finalize()
                elif kind == "end":
                    await stream.end()
                elif kind == "close":
                    await stream.close()
                else:
                    assert kind == "wait_event", kind
                    seen = 0
                    while seen < op.get("count", 1):
                        try:
                            event = await reader.__anext__()
                        except StopAsyncIteration:
                            break
                        events.append(event)
                        seen += event.type == op["type"]
        except BakbakError as exc:
            error = exc
        try:
            async for event in reader:
                events.append(event)
        except BakbakError as exc:
            error = error or exc
        if connect_error is not None and error is connect_error:
            error = None
        transcript = stream.transcript
        await stream.close()
        await client.close()
        server.assert_complete(None)
        connections = server.accepted
    _check_stream(scenario, events, transcript, error, connect_error, sleeps, connections)
