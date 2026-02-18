import os
from typing import List, Dict, Any

ASR_PROVIDER = os.getenv("ASR_PROVIDER", "stub")  # stub | faster_whisper
WHISPER_MODEL = os.getenv("WHISPER_MODEL", "tiny")  # tiny | base | small | medium | large-v3

def transcribe_stub(audio_path: str) -> dict:
    # Quick dummy transcript for pipeline testing
    return {
        "segments": [
            {"start": 0.0, "end": 3.0, "text": "Hello, thanks for calling support."},
            {"start": 3.0, "end": 7.0, "text": "I want a refund, I'm really upset about this."},
        ],
        "full_text": "Hello, thanks for calling support. I want a refund, I'm really upset about this."
    }

def transcribe_faster_whisper(audio_path: str) -> dict:
    # Lazy import so stub mode doesn’t require model download at runtime
    from faster_whisper import WhisperModel

    model = WhisperModel(WHISPER_MODEL, device="cpu", compute_type="int8")

    segments_out: List[Dict[str, Any]] = []
    full = []

    segments, info = model.transcribe(audio_path, vad_filter=True)
    for s in segments:
        text = (s.text or "").strip()
        segments_out.append({"start": float(s.start), "end": float(s.end), "text": text})
        if text:
            full.append(text)

    return {"segments": segments_out, "full_text": " ".join(full)}

def transcribe(audio_path: str) -> dict:
    if ASR_PROVIDER == "faster_whisper":
        return transcribe_faster_whisper(audio_path)
    return transcribe_stub(audio_path)
