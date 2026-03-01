"""
╔══════════════════════════════════════════════════════════════╗
║  stt-svc — Speech-to-Text Service                            ║
║  Primary: DeepGram Nova-3 (streaming, 99 languages)          ║
║  Fallback: OpenAI Whisper (self-hosted, offline capable)     ║
║                                                              ║
║  Consumes: Kafka voice.audio.raw                             ║
║  Publishes: Kafka voice.transcripts                          ║
║  Also exposes REST POST /api/transcribe for direct calls     ║
╚══════════════════════════════════════════════════════════════╝
"""

import os, json, base64, time, asyncio, logging, tempfile
from datetime import datetime
from typing import Optional
from pathlib import Path

import uvicorn
from fastapi import FastAPI, UploadFile, File, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

# ─── Config ───────────────────────────────────────────────────
KAFKA_BOOTSTRAP  = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
INPUT_TOPIC      = "voice.audio.raw"
OUTPUT_TOPIC     = "voice.transcripts"
CONSUMER_GROUP   = "stt-consumers"
STT_PRIMARY      = os.getenv("STT_PRIMARY", "deepgram")
DEEPGRAM_KEY     = os.getenv("DEEPGRAM_API_KEY", "")
WHISPER_MODEL    = os.getenv("WHISPER_MODEL_SIZE", "base")
SERVICE_NAME     = os.getenv("SERVICE_NAME", "stt-svc")

logging.basicConfig(level=logging.INFO, format=f"[{SERVICE_NAME}] %(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─── Metrics ──────────────────────────────────────────────────
TRANSCRIPTIONS   = Counter("stt_transcriptions_total", "Total transcriptions", ["engine", "language"])
STT_LATENCY      = Histogram("stt_latency_ms", "STT latency in ms", ["engine"],
                              buckets=[50, 100, 200, 300, 500, 750, 1000, 2000])
STT_ERRORS       = Counter("stt_errors_total", "STT errors", ["engine", "error_type"])
CONFIDENCE_HIST  = Histogram("stt_confidence_score", "Confidence scores", buckets=[0.1*i for i in range(11)])

# ─── App ──────────────────────────────────────────────────────
app = FastAPI(title="STT Service", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

producer:  Optional[AIOKafkaProducer]  = None
consumer:  Optional[AIOKafkaConsumer]  = None
_whisper_model = None   # lazy-loaded

# ─── Engine: DeepGram ─────────────────────────────────────────
async def transcribe_deepgram(audio_bytes: bytes, language: str = "en") -> dict:
    """Call DeepGram Nova-3 REST API for transcription."""
    import httpx
    t0 = time.monotonic()
    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            resp = await client.post(
                "https://api.deepgram.com/v1/listen",
                params={
                    "model": "nova-3",
                    "language": language,
                    "punctuate": "true",
                    "diarize": "true",
                    "smart_format": "true",
                    "detect_language": "true",
                },
                headers={"Authorization": f"Token {DEEPGRAM_KEY}", "Content-Type": "audio/wav"},
                content=audio_bytes,
            )
            resp.raise_for_status()
            data = resp.json()
        result = data["results"]["channels"][0]["alternatives"][0]
        latency_ms = (time.monotonic() - t0) * 1000
        STT_LATENCY.labels(engine="deepgram").observe(latency_ms)
        TRANSCRIPTIONS.labels(engine="deepgram", language=language).inc()

        detected_lang = data["results"]["channels"][0].get("detected_language", language)
        confidence = result.get("confidence", 0.0)
        CONFIDENCE_HIST.observe(confidence)

        return {
            "text":      result["transcript"],
            "confidence": confidence,
            "words":     result.get("words", []),
            "language":  detected_lang,
            "engine":    "deepgram",
            "latency_ms": round(latency_ms),
            "speakers":  data["results"].get("utterances", []),
        }
    except Exception as e:
        STT_ERRORS.labels(engine="deepgram", error_type=type(e).__name__).inc()
        raise

# ─── Engine: Whisper (fallback) ───────────────────────────────
def transcribe_whisper(audio_bytes: bytes, language: str = "en") -> dict:
    """Run OpenAI Whisper locally for fallback / offline environments."""
    global _whisper_model
    t0 = time.monotonic()
    try:
        import whisper
        if _whisper_model is None:
            log.info(f"Loading Whisper model: {WHISPER_MODEL}")
            _whisper_model = whisper.load_model(WHISPER_MODEL)

        # Write bytes to temp file
        with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as tf:
            tf.write(audio_bytes)
            tmp_path = tf.name

        result = _whisper_model.transcribe(
            tmp_path,
            language=None if language == "auto" else language[:2],
            word_timestamps=True,
            fp16=False,
        )
        Path(tmp_path).unlink(missing_ok=True)

        latency_ms = (time.monotonic() - t0) * 1000
        STT_LATENCY.labels(engine="whisper").observe(latency_ms)
        TRANSCRIPTIONS.labels(engine="whisper", language=language).inc()

        return {
            "text":       result["text"].strip(),
            "confidence": 0.9,  # Whisper doesn't return confidence
            "words":      [],
            "language":   result.get("language", language),
            "engine":     "whisper",
            "latency_ms": round(latency_ms),
            "speakers":   [],
        }
    except Exception as e:
        STT_ERRORS.labels(engine="whisper", error_type=type(e).__name__).inc()
        raise

# ─── Main Transcription Router ────────────────────────────────
async def transcribe(audio_bytes: bytes, language: str = "en") -> dict:
    """Try primary engine, fall back to secondary."""
    if STT_PRIMARY == "deepgram" and DEEPGRAM_KEY:
        try:
            return await transcribe_deepgram(audio_bytes, language)
        except Exception as e:
            log.warning(f"DeepGram failed ({e}), falling back to Whisper")
    # Fallback to Whisper (sync in thread pool)
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, transcribe_whisper, audio_bytes, language)

# ─── Kafka Consumer Loop ──────────────────────────────────────
async def kafka_consumer_loop():
    global consumer, producer
    consumer = AIOKafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="latest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    await consumer.start()
    await producer.start()
    log.info("Kafka consumer loop started")

    try:
        async for msg in consumer:
            event = msg.value
            if event.get("event") == "SESSION_END":
                continue  # skip end-of-session markers

            session_id = event.get("session_id")
            audio_b64  = event.get("audio_b64", "")
            language   = event.get("metadata", {}).get("language", "en")

            if not audio_b64:
                continue

            try:
                audio_bytes = base64.b64decode(audio_b64)
                result = await transcribe(audio_bytes, language)

                output = {
                    "session_id":   session_id,
                    "chunk_index":  event.get("chunk_index", 0),
                    "timestamp":    datetime.utcnow().isoformat() + "Z",
                    "transcript":   result["text"],
                    "confidence":   result["confidence"],
                    "language":     result["language"],
                    "engine":       result["engine"],
                    "latency_ms":   result["latency_ms"],
                    "words":        result.get("words", []),
                    "metadata":     event.get("metadata", {}),
                }
                await producer.send(OUTPUT_TOPIC, value=output, key=session_id.encode())
                log.info(f"[{session_id}] Transcribed ({result['engine']}): {result['text'][:60]!r}")

            except Exception as e:
                log.error(f"[{session_id}] Transcription error: {e}")
    finally:
        await consumer.stop()
        await producer.stop()

@app.on_event("startup")
async def startup():
    asyncio.create_task(kafka_consumer_loop())

# ─── REST Endpoint (direct call) ─────────────────────────────
@app.post("/api/transcribe")
async def transcribe_endpoint(
    file: UploadFile = File(...),
    language: str = "en"
):
    data = await file.read()
    result = await transcribe(data, language)
    return result

@app.get("/api/health")
async def health():
    return {"service": SERVICE_NAME, "status": "healthy", "engine": STT_PRIMARY,
            "timestamp": datetime.utcnow().isoformat() + "Z"}

@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8002, workers=2)
