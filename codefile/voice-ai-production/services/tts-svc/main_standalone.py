"""
╔══════════════════════════════════════════════════════════════╗
║  tts-svc — Standalone Text-to-Speech Service                  ║
║  Simplified version using gTTS fallback                      ║
╚══════════════════════════════════════════════════════════════╝
"""

import os, json, base64, time, asyncio, logging, tempfile
from datetime import datetime
from typing import Optional, Dict
from pathlib import Path

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST, CollectorRegistry
from starlette.responses import Response

# ─── Config ───────────────────────────────────────────────────
SERVICE_NAME = os.getenv("SERVICE_NAME", "tts-svc")
TTS_PRIMARY = os.getenv("TTS_PRIMARY", "gtts")
TTS_FALLBACK = os.getenv("TTS_FALLBACK", "gtts")

logging.basicConfig(level=logging.INFO, format=f"[{SERVICE_NAME}] %(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─── Metrics ──────────────────────────────────────────────────
REGISTRY = CollectorRegistry()
TTS_REQUESTS = Counter("tts_requests_total", "Total TTS requests", ["engine"], registry=REGISTRY)
TTS_LATENCY = Histogram("tts_latency_ms", "TTS generation latency", buckets=[100, 250, 500, 1000, 2000, 5000], registry=REGISTRY)
TTS_ERRORS = Counter("tts_errors_total", "Total TTS errors", registry=REGISTRY)

# ─── App ──────────────────────────────────────────────────────
app = FastAPI(title="Text-to-Speech Service", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

# ─── TTS Engines ───────────────────────────────────────────────
async def generate_speech_gtts(text: str, language: str = "en") -> bytes:
    """Generate speech using Google Text-to-Speech."""
    try:
        from gtts import gTTS
        import io
        
        tts = gTTS(text=text, lang=language, slow=False)
        
        # Save to temporary file and read back
        with tempfile.NamedTemporaryFile(suffix=".mp3", delete=False) as tf:
            tmp_path = tf.name
        
        tts.save(tmp_path)
        
        with open(tmp_path, "rb") as f:
            audio_bytes = f.read()
        
        Path(tmp_path).unlink(missing_ok=True)
        return audio_bytes
        
    except Exception as e:
        log.error(f"gTTS generation failed: {e}")
        raise

async def generate_speech_elevenlabs(text: str, voice_id: str = "21m00Tcm4TlvDq8ikWAM", emotion: str = "neutral") -> bytes:
    """Generate speech using ElevenLabs (if API key available)."""
    try:
        import httpx
        
        api_key = os.getenv("ELEVENLABS_API_KEY")
        if not api_key:
            raise Exception("ElevenLabs API key not configured")
        
        url = f"https://api.elevenlabs.io/v1/text-to-speech/{voice_id}"
        headers = {
            "Accept": "audio/mpeg",
            "Content-Type": "application/json",
            "xi-api-key": api_key
        }
        
        data = {
            "text": text,
            "model_id": "eleven_multilingual_v2",
            "voice_settings": {
                "stability": 0.75,
                "similarity_boost": 0.75,
                "style": 0.0,
                "use_speaker_boost": True
            }
        }
        
        async with httpx.AsyncClient(timeout=30.0) as client:
            response = await client.post(url, json=data, headers=headers)
            response.raise_for_status()
            return response.content
            
    except Exception as e:
        log.error(f"ElevenLabs generation failed: {e}")
        raise

async def generate_speech(text: str, language: str = "en", emotion: str = "neutral", engine: str = None) -> Dict:
    """Generate speech using the best available engine."""
    t0 = time.monotonic()
    
    if not engine:
        engine = TTS_PRIMARY
    
    audio_bytes = None
    used_engine = engine
    
    try:
        if engine == "elevenlabs" and os.getenv("ELEVENLABS_API_KEY"):
            try:
                audio_bytes = await generate_speech_elevenlabs(text, emotion=emotion)
                used_engine = "elevenlabs"
            except Exception as e:
                log.warning(f"ElevenLabs failed, falling back to gTTS: {e}")
                audio_bytes = await generate_speech_gtts(text, language)
                used_engine = "gtts"
        else:
            audio_bytes = await generate_speech_gtts(text, language)
            used_engine = "gtts"
        
        latency_ms = (time.monotonic() - t0) * 1000
        TTS_REQUESTS.labels(engine=used_engine).inc()
        TTS_LATENCY.observe(latency_ms)
        
        return {
            "audio_base64": base64.b64encode(audio_bytes).decode("utf-8"),
            "engine": used_engine,
            "size_bytes": len(audio_bytes),
            "latency_ms": round(latency_ms),
            "language": language,
            "emotion": emotion
        }
        
    except Exception as e:
        TTS_ERRORS.inc()
        log.error(f"TTS generation failed: {e}")
        raise HTTPException(status_code=500, detail=f"TTS generation failed: {str(e)}")

# ─── REST Endpoints ────────────────────────────────────────────
class TTSRequest(BaseModel):
    text: str
    language: str = "en"
    emotion: str = "neutral"
    engine: str = None
    voice_id: str = "21m00Tcm4TlvDq8ikWAM"

@app.post("/api/speak")
async def text_to_speech(req: TTSRequest):
    """Convert text to speech."""
    if not req.text.strip():
        raise HTTPException(status_code=400, detail="Text cannot be empty")
    
    log.info(f"TTS request: '{req.text[:50]}...' using {req.engine or TTS_PRIMARY}")
    
    result = await generate_speech(
        text=req.text,
        language=req.language,
        emotion=req.emotion,
        engine=req.engine
    )
    
    return result

@app.post("/api/speak/simple")
async def text_to_speech_simple(text: str, language: str = "en", emotion: str = "neutral"):
    """Simple TTS endpoint."""
    return await generate_speech(text=text, language=language, emotion=emotion)

@app.get("/api/voices")
async def get_voices():
    """Get available voices."""
    return {
        "elevenlabs": {
            "available": bool(os.getenv("ELEVENLABS_API_KEY")),
            "voices": [
                {"id": "21m00Tcm4TlvDq8ikWAM", "name": "Rachel", "language": "en"},
                {"id": "AZnzlk1XvdvUeBnXmlld9L", "name": "Adam", "language": "en"},
                {"id": "D38z5RkWbvufy5RNuVyfL0", "name": "Sam", "language": "en"},
            ] if os.getenv("ELEVENLABS_API_KEY") else []
        },
        "gtts": {
            "available": True,
            "languages": [
                {"code": "en", "name": "English"},
                {"code": "es", "name": "Spanish"},
                {"code": "fr", "name": "French"},
                {"code": "de", "name": "German"},
                {"code": "it", "name": "Italian"},
                {"code": "pt", "name": "Portuguese"},
                {"code": "ru", "name": "Russian"},
                {"code": "ja", "name": "Japanese"},
                {"code": "ko", "name": "Korean"},
                {"code": "zh", "name": "Chinese"},
            ]
        }
    }

@app.get("/api/health")
async def health():
    """Health check endpoint."""
    return {
        "service": SERVICE_NAME,
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "primary_engine": TTS_PRIMARY,
        "fallback_engine": TTS_FALLBACK,
        "elevenlabs_configured": bool(os.getenv("ELEVENLABS_API_KEY"))
    }

@app.get("/metrics")
async def metrics():
    """Prometheus metrics endpoint."""
    return Response(generate_latest(REGISTRY), media_type=CONTENT_TYPE_LATEST)

if __name__ == "__main__":
    uvicorn.run("main_standalone:app", host="0.0.0.0", port=8008, workers=1)
