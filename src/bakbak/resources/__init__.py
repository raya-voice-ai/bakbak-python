"""API resources: ``client.tts``, ``client.stt`` and ``client.voices``."""

from .stt import STT, AsyncSTT
from .tts import TTS, AsyncTTS
from .voices import AsyncVoices, Voices

__all__ = ["STT", "TTS", "AsyncSTT", "AsyncTTS", "AsyncVoices", "Voices"]
