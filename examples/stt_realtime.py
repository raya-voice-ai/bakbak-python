"""Transcribe audio in real time over the k1 stream.

    python examples/stt_realtime.py call.wav

The WAV must be 16-bit PCM (any rate from 8 to 48 kHz, mono or stereo); it is
sent at real-time pace, as a microphone or a phone call would send it, and
the text is printed as it arrives: final words in plain text, the words still
being decided after them in brackets. Without a file, it streams a sentence
Bakbak speaks first.
"""

from __future__ import annotations

import asyncio
import io
import sys
import wave

from _settings import LANGUAGE, MODEL, VOICE_ID

from bakbak import AsyncBakbak

FRAME_MS = 20  # what a microphone or telephony stack delivers at a time


async def main() -> None:
    client = AsyncBakbak()
    if len(sys.argv) > 1:
        with open(sys.argv[1], "rb") as f:
            wav = f.read()
    else:
        audio = await client.tts.generate(
            text="नमस्ते, मेरा पैकेज आज शाम तक पहुँच जाएगा। क्या आप समय बदल सकते हैं?",
            voice_id=VOICE_ID,
            language=LANGUAGE,
            model=MODEL,
            output_format={"container": "wav", "encoding": "pcm_s16le", "sample_rate": 16000},
        )
        wav = audio.data
    with wave.open(io.BytesIO(wav)) as w:
        if w.getsampwidth() != 2:
            raise SystemExit("this example sends 16-bit PCM WAV files")
        rate, channels = w.getframerate(), w.getnchannels()
        pcm = w.readframes(w.getnframes())

    step = rate * channels * 2 * FRAME_MS // 1000
    async with client.stt.stream(
        sample_rate=rate,
        num_channels=channels,
        language_hints=[LANGUAGE],
        enable_endpoint_detection=True,
    ) as stream:

        async def microphone() -> None:
            for i in range(0, len(pcm), step):
                await stream.send(pcm[i : i + step])
                await asyncio.sleep(FRAME_MS / 1000)
            await stream.end()

        feeder = asyncio.create_task(microphone())
        async for event in stream:
            if event.type == "transcript":
                print(f"\r{stream.transcript}[{event.partial}]", end="", flush=True)
            elif event.type == "end_of_turn":
                print(f"\n— end of turn: {event.transcript!r}")
            elif event.type == "finished":
                print(f"\n{event.transcript}")
        await feeder
    await client.close()


asyncio.run(main())
