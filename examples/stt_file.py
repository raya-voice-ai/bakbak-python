"""Transcribe a whole file with k1.

    python examples/stt_file.py call.wav [language]

WAV or MP3, up to 32 MiB. Without a file, it transcribes a sentence Bakbak
speaks first.
"""

from __future__ import annotations

import sys

from _settings import LANGUAGE, MODEL, VOICE_ID

from bakbak import Bakbak

client = Bakbak()

if len(sys.argv) > 1:
    file: str | bytes = sys.argv[1]
    language = sys.argv[2] if len(sys.argv) > 2 else None
else:
    file = client.tts.generate(
        text="नमस्ते, मेरा पैकेज आज शाम तक पहुँच जाएगा।",
        voice_id=VOICE_ID,
        language=LANGUAGE,
        model=MODEL,
        output_format={"container": "wav", "encoding": "pcm_s16le", "sample_rate": 16000},
    ).data
    language = LANGUAGE

result = (
    client.stt.transcribe(file=file, language=language)
    if language
    else client.stt.transcribe(file=file)
)
print(result.transcript)
for segment in result.segments:
    print(f"  [{segment.start_ms}-{segment.end_ms} ms] {segment.text}")
print(f"language={result.language} duration_ms={result.duration_ms} request_id={result.request_id}")
