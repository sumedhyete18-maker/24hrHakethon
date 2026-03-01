"""
╔══════════════════════════════════════════════════════════════╗
║  tts-svc — Text-to-Speech Service                            ║
║  Primary:  ElevenLabs Multilingual v2 (streaming)            ║
║  Fallback: Coqui XTTS v2 (self-hosted)                       ║
║  Emergency: gTTS (offline-capable)                           ║
║                                                              ║
║  Emotion-adaptive voice styles:                              ║
║  angry/frustrated → calm, measured pace                      ║
║  fearful/sad      → warm, reassuring tone                    ║
║  happy            → upbeat, energetic                        ║
║  neutral          → professional, clear                      ║
║                                                              ║
║  ENDPOINTS:                                                  ║
║  POST /api/speak         — Full audio response (base64)      ║
║  POST /api/speak/stream  — Streaming audio chunks            ║
║  GET  /api/voices        — List available voices             ║
╚══════════════════════════════════════════════════════════════╝
"""

import os, json, time, asyncio, logging, hashlib, base64
from datetime import datetime
from typing import Optional, AsyncGenerator
from pathlib import Path

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

# ─── Config ───────────────────────────────────────────────────
ELEVENLABS_KEY    = os.getenv("ELEVENLABS_API_KEY", "")
ELEVENLABS_VOICE  = os.getenv("ELEVENLABS_VOICE_ID", "21m00Tcm4TlvDq8ikWAM")  # Rachel
ELEVENLABS_MODEL  = os.getenv("ELEVENLABS_MODEL", "eleven_multilingual_v2")
TTS_PRIMARY       = os.getenv("TTS_PRIMARY", "elevenlabs")
CACHE_DIR         = Path(os.getenv("TTS_CACHE_DIR", "/tmp/tts_cache"))
CACHE_DIR.mkdir(parents=True, exist_ok=True)
SERVICE_NAME      = os.getenv("SERVICE_NAME", "tts-svc")

logging.basicConfig(level=logging.INFO, format=f"[{SERVICE_NAME}] %(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─── Metrics ──────────────────────────────────────────────────
TTS_REQUESTS  = Counter("tts_requests_total", "TTS requests", ["engine"])
TTS_LATENCY   = Histogram("tts_latency_ms", "First audio byte latency", ["engine"],
                           buckets=[50,100,150,200,300,500,750,1000])
TTS_CACHE_HITS= Counter("tts_cache_hits_total", "Cache hits")
TTS_ERRORS    = Counter("tts_errors_total", "TTS errors", ["engine"])

# ─── Emotion → Voice Settings ────────────────────────────────
# ElevenLabs voice settings per emotion
EMOTION_VOICE_SETTINGS = {
    "angry":      {"stability": 0.8, "similarity_boost": 0.7, "style": 0.2, "speed": 0.9},
    "frustrated": {"stability": 0.75,"similarity_boost": 0.7, "style": 0.2, "speed": 0.95},
    "fearful":    {"stability": 0.9, "similarity_boost": 0.8, "style": 0.1, "speed": 0.85},
    "sad":        {"stability": 0.85,"similarity_boost": 0.75,"style": 0.1, "speed": 0.85},
    "happy":      {"stability": 0.5, "similarity_boost": 0.8, "style": 0.7, "speed": 1.1},
    "surprised":  {"stability": 0.6, "similarity_boost": 0.8, "style": 0.5, "speed": 1.0},
    "disgusted":  {"stability": 0.8, "similarity_boost": 0.7, "style": 0.2, "speed": 0.95},
    "neutral":    {"stability": 0.7, "similarity_boost": 0.75,"style": 0.3, "speed": 1.0},
}

LANGUAGE_VOICES = {
    "en": "21m00Tcm4TlvDq8ikWAM",  # Rachel (English)
    "es": "VR6AewLTigWG4xSOukaG",  # Arnold (works for Spanish)
    "fr": "ThT5KcBeYPX3keUQqHPh",  # Dorothy
    "de": "GBv7mTt0atIp3Br8iCZE",  # Thomas
    "zh": "jBpfuIE2acCO8z3wKNLl",  # Gigi
    "ja": "jsCqWAovK2LkecY7zXl4",  # Freya
    # Add more voice IDs as needed
}

# ─── ElevenLabs ───────────────────────────────────────────────
async def speak_elevenlabs(text: str, emotion: str = "neutral", language: str = "en") -> AsyncGenerator[bytes, None]:
    """Stream audio from ElevenLabs with emotion-adaptive voice settings."""
    import httpx
    t0 = time.monotonic()
    settings = EMOTION_VOICE_SETTINGS.get(emotion, EMOTION_VOICE_SETTINGS["neutral"])
    voice_id  = LANGUAGE_VOICES.get(language[:2], ELEVENLABS_VOICE)

    url = f"https://api.elevenlabs.io/v1/text-to-speech/{voice_id}/stream"
    headers = {"xi-api-key": ELEVENLABS_KEY, "Content-Type": "application/json"}
    payload = {
        "text": text,
        "model_id": ELEVENLABS_MODEL,
        "voice_settings": {
            "stability":        settings["stability"],
            "similarity_boost": settings["similarity_boost"],
            "style":            settings.get("style", 0.3),
            "use_speaker_boost":True,
        },
    }
    first_chunk = True
    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            async with client.stream("POST", url, headers=headers, json=payload) as resp:
                resp.raise_for_status()
                async for chunk in resp.aiter_bytes(chunk_size=4096):
                    if chunk:
                        if first_chunk:
                            TTS_LATENCY.labels(engine="elevenlabs").observe(
                                (time.monotonic() - t0) * 1000)
                            first_chunk = False
                        yield chunk
        TTS_REQUESTS.labels(engine="elevenlabs").inc()
    except Exception as e:
        TTS_ERRORS.labels(engine="elevenlabs").inc()
        raise

async def speak_gtts(text: str, language: str = "en") -> bytes:
    """gTTS fallback — returns full audio bytes."""
    import io
    from gtts import gTTS
    loop = asyncio.get_event_loop()
    def _do():
        buf = io.BytesIO()
        gTTS(text=text, lang=language[:2], slow=False).write_to_fp(buf)
        buf.seek(0)
        return buf.read()
    t0 = time.monotonic()
    data = await loop.run_in_executor(None, _do)
    TTS_LATENCY.labels(engine="gtts").observe((time.monotonic() - t0) * 1000)
    TTS_REQUESTS.labels(engine="gtts").inc()
    return data

async def speak_pyttsx3(text: str) -> bytes:
    """pyttsx3 offline TTS — returns WAV bytes."""
    import io, pyttsx3, tempfile
    loop = asyncio.get_event_loop()
    def _do():
        eng = pyttsx3.init()
        with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as tf:
            tmp = tf.name
        eng.save_to_file(text, tmp)
        eng.runAndWait()
        eng.stop()
        with open(tmp, "rb") as f:
            data = f.read()
        Path(tmp).unlink(missing_ok=True)
        return data
    t0 = time.monotonic()
    data = await loop.run_in_executor(None, _do)
    TTS_LATENCY.labels(engine="pyttsx3").observe((time.monotonic() - t0) * 1000)
    TTS_REQUESTS.labels(engine="pyttsx3").inc()
    return data

# ─── Cache Helper ────────────────────────────────────────────
def cache_key(text: str, emotion: str, language: str) -> str:
    return hashlib.md5(f"{text}|{emotion}|{language}".encode()).hexdigest()

def get_cached(key: str) -> Optional[bytes]:
    path = CACHE_DIR / f"{key}.mp3"
    if path.exists() and (time.time() - path.stat().st_mtime) < 86400:  # 24h TTL
        TTS_CACHE_HITS.inc()
        return path.read_bytes()
    return None

def set_cache(key: str, data: bytes):
    (CACHE_DIR / f"{key}.mp3").write_bytes(data)

# ─── Main Speak Function ─────────────────────────────────────
async def speak(text: str, emotion: str = "neutral", language: str = "en") -> tuple[bytes, str]:
    """
    Returns (audio_bytes, engine_name).
    Tries engines in priority order with cache.
    """
    key = cache_key(text, emotion, language)
    cached = get_cached(key)
    if cached:
        return cached, "cache"

    # Try ElevenLabs
    if ELEVENLABS_KEY and TTS_PRIMARY in ("elevenlabs", "auto"):
        try:
            chunks = []
            async for chunk in speak_elevenlabs(text, emotion, language):
                chunks.append(chunk)
            data = b"".join(chunks)
            set_cache(key, data)
            return data, "elevenlabs"
        except Exception as e:
            log.warning(f"ElevenLabs failed ({e}), trying fallback")

    # Try gTTS
    try:
        data = await speak_gtts(text, language)
        set_cache(key, data)
        return data, "gtts"
    except Exception as e:
        log.warning(f"gTTS failed ({e}), trying pyttsx3")

    # Last resort: pyttsx3
    data = await speak_pyttsx3(text)
    return data, "pyttsx3"

# ─── App + Routes ─────────────────────────────────────────────
app = FastAPI(title="TTS Service", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

class SpeakRequest(BaseModel):
    text: str
    emotion: str = "neutral"
    language: str = "en"
    format: str = "base64"  # base64 | stream

@app.post("/api/speak")
async def speak_endpoint(req: SpeakRequest):
    if len(req.text) > 5000:
        raise HTTPException(400, "Text too long (max 5000 chars)")
    data, engine = await speak(req.text, req.emotion, req.language)
    return {
        "audio_base64": base64.b64encode(data).decode(),
        "format":       "mp3",
        "engine":       engine,
        "size_bytes":   len(data),
        "emotion_used": req.emotion,
        "language":     req.language,
        "timestamp":    datetime.utcnow().isoformat() + "Z",
    }

@app.post("/api/speak/stream")
async def speak_stream(req: SpeakRequest):
    """Stream audio directly — first bytes arrive ~180ms with ElevenLabs."""
    if not ELEVENLABS_KEY:
        # Fallback: collect full audio then stream
        data, _ = await speak(req.text, req.emotion, req.language)
        async def _send():
            yield data
        return StreamingResponse(_send(), media_type="audio/mpeg")

    async def _stream():
        async for chunk in speak_elevenlabs(req.text, req.emotion, req.language):
            yield chunk

    return StreamingResponse(_stream(), media_type="audio/mpeg",
                              headers={"Cache-Control": "no-cache", "X-Content-Type-Options": "nosniff"})

@app.get("/api/voices")
async def list_voices():
    voices = [
        {"id": "rachel",  "name": "Rachel",  "language": "en",  "style": "professional"},
        {"id": "arnold",  "name": "Arnold",  "language": "es",  "style": "warm"},
        {"id": "dorothy", "name": "Dorothy", "language": "fr",  "style": "elegant"},
        {"id": "thomas",  "name": "Thomas",  "language": "de",  "style": "formal"},
        {"id": "gigi",    "name": "Gigi",    "language": "zh",  "style": "friendly"},
        {"id": "freya",   "name": "Freya",   "language": "ja",  "style": "natural"},
    ]
    return {"voices": voices, "engine": TTS_PRIMARY,
            "elevenlabs_available": bool(ELEVENLABS_KEY)}

@app.get("/api/health")
async def health():
    return {"service": SERVICE_NAME, "status": "healthy",
            "engine": TTS_PRIMARY, "elevenlabs": bool(ELEVENLABS_KEY),
            "cache_files": len(list(CACHE_DIR.glob("*.mp3"))),
            "timestamp": datetime.utcnow().isoformat() + "Z"}

@app.delete("/api/cache")
async def clear_cache():
    n = 0
    for f in CACHE_DIR.glob("*.mp3"):
        f.unlink(); n += 1
    return {"cleared": n}

@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8008, workers=2)
