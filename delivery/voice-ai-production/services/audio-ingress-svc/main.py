"""
╔══════════════════════════════════════════════════════════════╗
║  audio-ingress-svc                                           ║
║  Receives WebRTC/WebSocket audio, chunks to 100ms windows,  ║
║  publishes raw PCM chunks to Kafka: voice.audio.raw          ║
║                                                              ║
║  ENDPOINTS:                                                  ║
║  WS  /ws/stream/{session_id}    — Live audio stream          ║
║  POST /api/upload               — One-shot audio upload      ║
║  GET  /api/health               — Health check               ║
╚══════════════════════════════════════════════════════════════╝
"""

import os, uuid, json, time, asyncio, base64, logging
from datetime import datetime
from typing import Optional

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, UploadFile, File, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from aiokafka import AIOKafkaProducer
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

# ─── Config ───────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
AUDIO_TOPIC     = "voice.audio.raw"
CHUNK_MS        = int(os.getenv("AUDIO_CHUNK_MS", 100))
SAMPLE_RATE     = int(os.getenv("AUDIO_SAMPLE_RATE", 16000))
MAX_SESSION_S   = int(os.getenv("MAX_SESSION_DURATION", 1800))
SERVICE_NAME    = os.getenv("SERVICE_NAME", "audio-ingress-svc")

logging.basicConfig(level=logging.INFO, format=f"[{SERVICE_NAME}] %(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─── Metrics ──────────────────────────────────────────────────
ACTIVE_SESSIONS  = Gauge("audio_active_sessions_total", "Active WebSocket sessions")
BYTES_RECEIVED   = Counter("audio_bytes_received_total", "Total audio bytes received")
CHUNKS_PUBLISHED = Counter("audio_chunks_published_total", "Chunks published to Kafka")
CHUNK_LATENCY    = Histogram("audio_chunk_publish_latency_ms", "Kafka publish latency in ms",
                              buckets=[1, 5, 10, 25, 50, 100, 200])

# ─── App ──────────────────────────────────────────────────────
app = FastAPI(title="Audio Ingress Service", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

producer: Optional[AIOKafkaProducer] = None

@app.on_event("startup")
async def startup():
    global producer
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        compression_type="gzip",
        linger_ms=5,          # batch small messages
        acks="all",
    )
    await producer.start()
    log.info(f"Kafka producer connected to {KAFKA_BOOTSTRAP}")

@app.on_event("shutdown")
async def shutdown():
    if producer:
        await producer.stop()

# ─── Helpers ──────────────────────────────────────────────────
async def publish_chunk(session_id: str, chunk_index: int, audio_data: bytes, metadata: dict):
    """Publish a single audio chunk to Kafka."""
    t0 = time.monotonic()
    message = {
        "session_id":  session_id,
        "chunk_index": chunk_index,
        "timestamp":   datetime.utcnow().isoformat() + "Z",
        "sample_rate": SAMPLE_RATE,
        "channels":    1,
        "encoding":    "pcm_s16le",
        "audio_b64":   base64.b64encode(audio_data).decode(),
        "metadata":    metadata,
    }
    await producer.send_and_wait(AUDIO_TOPIC, value=message, key=session_id.encode())
    latency_ms = (time.monotonic() - t0) * 1000
    CHUNK_LATENCY.observe(latency_ms)
    CHUNKS_PUBLISHED.inc()

# ─── WebSocket Endpoint ───────────────────────────────────────
@app.websocket("/ws/stream/{session_id}")
async def audio_stream(websocket: WebSocket, session_id: str):
    """
    Real-time audio streaming endpoint.
    Client sends raw PCM audio frames continuously.
    Server chunks them into 100ms windows and publishes to Kafka.
    """
    await websocket.accept()
    ACTIVE_SESSIONS.inc()
    chunk_index = 0
    buffer = bytearray()
    chunk_bytes = int(SAMPLE_RATE * 2 * CHUNK_MS / 1000)  # 16-bit = 2 bytes/sample
    session_start = time.monotonic()

    # Get session metadata from initial handshake
    try:
        init_msg = await asyncio.wait_for(websocket.receive_json(), timeout=5.0)
        metadata = {
            "user_id":   init_msg.get("user_id", "anonymous"),
            "language":  init_msg.get("language", "en"),
            "client_ip": websocket.client.host if websocket.client else "unknown",
        }
        log.info(f"Session {session_id} started | user={metadata['user_id']} lang={metadata['language']}")
        await websocket.send_json({"status": "ready", "session_id": session_id})
    except Exception as e:
        log.warning(f"Session {session_id} failed handshake: {e}")
        metadata = {"user_id": "anonymous", "language": "en"}

    try:
        while True:
            # Check session duration limit
            if time.monotonic() - session_start > MAX_SESSION_S:
                await websocket.send_json({"status": "timeout", "message": "Max session duration reached"})
                break

            try:
                raw = await asyncio.wait_for(websocket.receive_bytes(), timeout=30.0)
            except asyncio.TimeoutError:
                log.info(f"Session {session_id} timed out (no audio for 30s)")
                break

            BYTES_RECEIVED.inc(len(raw))
            buffer.extend(raw)

            # Emit 100ms chunks
            while len(buffer) >= chunk_bytes:
                chunk = bytes(buffer[:chunk_bytes])
                del buffer[:chunk_bytes]
                await publish_chunk(session_id, chunk_index, chunk, metadata)
                chunk_index += 1

    except WebSocketDisconnect:
        log.info(f"Session {session_id} disconnected after {chunk_index} chunks")
    except Exception as e:
        log.error(f"Session {session_id} error: {e}")
    finally:
        ACTIVE_SESSIONS.dec()
        # Flush remaining buffer
        if buffer:
            await publish_chunk(session_id, chunk_index, bytes(buffer), metadata)
        # Publish end-of-session signal
        if producer:
            await producer.send(AUDIO_TOPIC, value={
                "session_id": session_id, "event": "SESSION_END",
                "total_chunks": chunk_index, "timestamp": datetime.utcnow().isoformat() + "Z"
            }, key=session_id.encode())

# ─── HTTP Upload (one-shot) ───────────────────────────────────
@app.post("/api/upload")
async def upload_audio(
    file: UploadFile = File(...),
    user_id: str = "anonymous",
    language: str = "en"
):
    """Upload a complete audio file for processing (non-streaming path)."""
    if not file.content_type or not file.content_type.startswith("audio/"):
        raise HTTPException(400, "File must be an audio type")

    session_id = uuid.uuid4().hex
    data = await file.read()

    if len(data) > 25 * 1024 * 1024:  # 25MB limit
        raise HTTPException(413, "Audio file too large (max 25MB)")

    metadata = {"user_id": user_id, "language": language, "upload_mode": True}
    # Publish as single chunk
    await publish_chunk(session_id, 0, data, metadata)
    # Send end signal
    await producer.send(AUDIO_TOPIC, value={
        "session_id": session_id, "event": "SESSION_END",
        "total_chunks": 1, "timestamp": datetime.utcnow().isoformat() + "Z"
    }, key=session_id.encode())

    BYTES_RECEIVED.inc(len(data))
    return {"session_id": session_id, "bytes": len(data), "status": "queued"}

# ─── Health + Metrics ────────────────────────────────────────
@app.get("/api/health")
async def health():
    return {
        "service": SERVICE_NAME,
        "status": "healthy",
        "kafka": KAFKA_BOOTSTRAP,
        "timestamp": datetime.utcnow().isoformat() + "Z"
    }

@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8001, ws_ping_interval=20, ws_ping_timeout=20)
