"""
╔══════════════════════════════════════════════════════════════╗
║  emotion-svc — Emotion Detection Service                     ║
║  Primary: HuBERT SER (Speech Emotion Recognition)            ║
║  Secondary: Text-level sentiment via keyword + valence model ║
║                                                              ║
║  Outputs 8-class emotion vector:                             ║
║  neutral, happy, sad, angry, fearful, surprised,             ║
║  disgusted, frustrated                                        ║
║                                                              ║
║  Consumes: Kafka voice.audio.raw                             ║
║  Publishes: Kafka voice.emotions                             ║
╚══════════════════════════════════════════════════════════════╝
"""

import os, json, base64, time, asyncio, logging, tempfile
from datetime import datetime
from typing import Optional, Dict
from pathlib import Path

import uvicorn
import numpy as np
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

# ─── Config ───────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
INPUT_TOPIC     = "voice.audio.raw"
OUTPUT_TOPIC    = "voice.emotions"
CONSUMER_GROUP  = "emotion-consumers"
SERVICE_NAME    = os.getenv("SERVICE_NAME", "emotion-svc")
MODEL_PATH      = os.getenv("EMOTION_MODEL_PATH", "/models/hubert_emotion")

EMOTION_CLASSES = ["neutral", "happy", "sad", "angry", "fearful", "surprised", "disgusted", "frustrated"]
VALENCE_MAP = {  # Positive = high urgency concern, negative = may need care
    "neutral":    0.0,
    "happy":      0.9,
    "sad":       -0.7,
    "angry":     -0.8,
    "fearful":   -0.9,
    "surprised":  0.3,
    "disgusted": -0.6,
    "frustrated":-0.7,
}
AROUSAL_MAP = {  # High arousal = urgency signal
    "neutral":    0.1,
    "happy":      0.6,
    "sad":        0.2,
    "angry":      0.9,
    "fearful":    0.8,
    "surprised":  0.7,
    "disgusted":  0.5,
    "frustrated": 0.8,
}

logging.basicConfig(level=logging.INFO, format=f"[{SERVICE_NAME}] %(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─── Metrics ──────────────────────────────────────────────────
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST, CollectorRegistry

# Create a custom registry to avoid conflicts
REGISTRY = CollectorRegistry()
EMOTIONS_DETECTED  = Counter("emotion_detections_total", "Total detections", ["emotion"], registry=REGISTRY)
EMOTION_LATENCY    = Histogram("emotion_latency_ms", "Latency ms", buckets=[10, 25, 50, 100, 200, 500], registry=REGISTRY)
ANGER_RATE         = Counter("emotion_anger_events_total", "Anger/frustrated events", registry=REGISTRY)
DISTRESS_RATE      = Counter("emotion_distress_events_total", "Fear/sad events", registry=REGISTRY)

# ─── App ──────────────────────────────────────────────────────
app = FastAPI(title="Emotion Service", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

_emotion_model = None   # lazy-loaded HuBERT pipeline

# ─── Audio Feature Extraction ────────────────────────────────
def extract_audio_features(audio_bytes: bytes, sample_rate: int = 16000) -> dict:
    """Extract acoustic features for emotion from raw PCM."""
    try:
        import librosa
        import io, soundfile as sf

        # Convert raw bytes to numpy array
        try:
            audio, sr = sf.read(io.BytesIO(audio_bytes))
        except Exception:
            # Treat as raw 16-bit PCM
            audio = np.frombuffer(audio_bytes, dtype=np.int16).astype(np.float32) / 32768.0
            sr = sample_rate

        if len(audio) == 0:
            return {}

        # Resample if needed
        if sr != 16000:
            audio = librosa.resample(audio, orig_sr=sr, target_sr=16000)

        # MFCCs (40 coefficients)
        mfccs = librosa.feature.mfcc(y=audio, sr=16000, n_mfcc=40)

        # Pitch / F0
        pitches, magnitudes = librosa.piptrack(y=audio, sr=16000)
        pitch_mean = float(np.mean(pitches[pitches > 0])) if np.any(pitches > 0) else 0.0

        # Energy / RMS
        rms = float(np.sqrt(np.mean(audio ** 2)))

        # Speaking rate (zero crossing rate proxy)
        zcr = float(np.mean(librosa.feature.zero_crossing_rate(audio)))

        # Spectral centroid
        spec_centroid = float(np.mean(librosa.feature.spectral_centroid(y=audio, sr=16000)))

        return {
            "mfcc_mean":       mfccs.mean(axis=1).tolist(),
            "mfcc_std":        mfccs.std(axis=1).tolist(),
            "pitch_mean":      pitch_mean,
            "rms_energy":      rms,
            "zcr":             zcr,
            "spectral_centroid": spec_centroid,
        }
    except Exception as e:
        log.warning(f"Feature extraction failed: {e}")
        return {}

# ─── Emotion Inference ────────────────────────────────────────
async def detect_emotion(audio_bytes: bytes) -> dict:
    """
    Detect emotion from audio. Uses HuBERT model if available,
    falls back to rule-based feature analysis.
    """
    global _emotion_model
    t0 = time.monotonic()

    try:
        # Try HuBERT via transformers pipeline
        if _emotion_model is None:
            try:
                from transformers import pipeline
                _emotion_model = pipeline(
                    "audio-classification",
                    model="ehcalabres/wav2vec2-lg-xlsr-en-speech-emotion-recognition",
                    device=-1,  # CPU; use 0 for GPU
                )
                log.info("HuBERT emotion model loaded")
            except Exception as e:
                log.warning(f"Could not load HuBERT model: {e}. Using rule-based fallback.")
                _emotion_model = "rule_based"

        scores = {cls: 0.0 for cls in EMOTION_CLASSES}

        if _emotion_model != "rule_based":
            # HuBERT inference
            import io, soundfile as sf
            try:
                audio, sr = sf.read(io.BytesIO(audio_bytes))
            except Exception:
                audio = np.frombuffer(audio_bytes, dtype=np.int16).astype(np.float32) / 32768.0
                sr = 16000

            with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as tf:
                sf.write(tf.name, audio, sr)
                tmp_path = tf.name

            loop = asyncio.get_event_loop()
            raw_results = await loop.run_in_executor(None, lambda: _emotion_model(tmp_path))
            Path(tmp_path).unlink(missing_ok=True)

            # Map model labels to our classes
            label_map = {
                "angry": "angry", "anger": "angry",
                "happy": "happy", "happiness": "happy", "joy": "happy",
                "sad": "sad", "sadness": "sad",
                "fear": "fearful", "fearful": "fearful",
                "disgust": "disgusted", "disgusted": "disgusted",
                "surprise": "surprised", "surprised": "surprised",
                "neutral": "neutral",
                "frustrated": "frustrated",
            }
            for item in raw_results:
                mapped = label_map.get(item["label"].lower(), "neutral")
                scores[mapped] = max(scores[mapped], item["score"])

        else:
            # Rule-based fallback using acoustic features
            features = extract_audio_features(audio_bytes)
            if features:
                rms    = features.get("rms_energy", 0)
                zcr    = features.get("zcr", 0)
                pitch  = features.get("pitch_mean", 0)

                if rms > 0.1 and zcr > 0.1:     scores["angry"] = 0.6
                elif rms > 0.05 and pitch > 200: scores["happy"] = 0.5
                elif rms < 0.02:                  scores["sad"] = 0.4
                elif zcr > 0.15:                  scores["fearful"] = 0.4
                else:                             scores["neutral"] = 0.7

            # Normalize
            total = sum(scores.values()) or 1
            scores = {k: v/total for k, v in scores.items()}

        # Determine dominant emotion
        dominant = max(scores, key=scores.get)
        confidence = scores[dominant]
        EMOTIONS_DETECTED.labels(emotion=dominant).inc()

        if dominant in ("angry", "frustrated"):
            ANGER_RATE.inc()
        if dominant in ("fearful", "sad"):
            DISTRESS_RATE.inc()

        latency_ms = (time.monotonic() - t0) * 1000
        EMOTION_LATENCY.observe(latency_ms)

        return {
            "dominant_emotion": dominant,
            "confidence":       round(confidence, 3),
            "scores":           {k: round(v, 3) for k, v in scores.items()},
            "valence":          VALENCE_MAP[dominant],
            "arousal":          AROUSAL_MAP[dominant],
            "is_distress":      dominant in ("angry", "fearful", "frustrated", "sad"),
            "latency_ms":       round(latency_ms),
        }

    except Exception as e:
        log.error(f"Emotion detection error: {e}")
        # Safe default
        return {
            "dominant_emotion": "neutral",
            "confidence": 0.5,
            "scores": {cls: (1.0/len(EMOTION_CLASSES)) for cls in EMOTION_CLASSES},
            "valence": 0.0,
            "arousal": 0.1,
            "is_distress": False,
            "latency_ms": 0,
            "error": str(e),
        }

# ─── Kafka Consumer Loop ──────────────────────────────────────
async def kafka_consumer_loop():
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
    log.info("Emotion consumer loop started")

    try:
        async for msg in consumer:
            event = msg.value
            if event.get("event") == "SESSION_END":
                continue

            session_id = event.get("session_id")
            audio_b64  = event.get("audio_b64", "")
            if not audio_b64:
                continue

            try:
                audio_bytes  = base64.b64decode(audio_b64)
                emotion_data = await detect_emotion(audio_bytes)
                output = {
                    "session_id":  session_id,
                    "chunk_index": event.get("chunk_index", 0),
                    "timestamp":   datetime.utcnow().isoformat() + "Z",
                    **emotion_data,
                }
                await producer.send(OUTPUT_TOPIC, value=output, key=session_id.encode())
                log.info(f"[{session_id}] Emotion: {emotion_data['dominant_emotion']} ({emotion_data['confidence']:.2f})")
            except Exception as e:
                log.error(f"[{session_id}] Emotion error: {e}")
    finally:
        await consumer.stop()
        await producer.stop()

@app.on_event("startup")
async def startup():
    asyncio.create_task(kafka_consumer_loop())

# ─── REST Endpoint ────────────────────────────────────────────
class TextEmotionRequest(BaseModel):
    text: str
    session_id: str = "direct"

@app.post("/api/analyze/text")
async def analyze_text_emotion(req: TextEmotionRequest):
    """Analyze emotion from text (lightweight path)."""
    text = req.text.lower()
    # Simple keyword-based valence
    angry_words   = ["angry", "furious", "hate", "terrible", "awful", "stupid", "worst", "useless"]
    happy_words   = ["great", "excellent", "amazing", "love", "perfect", "wonderful", "fantastic"]
    sad_words     = ["sad", "depressed", "unhappy", "miserable", "hopeless", "disappointed"]
    fearful_words = ["scared", "afraid", "worried", "anxious", "terrified", "panic"]
    frustrated    = ["frustrated", "fed up", "annoying", "ridiculous", "unacceptable"]

    scores = {cls: 0.0 for cls in EMOTION_CLASSES}
    scores["neutral"] = 0.5

    for w in angry_words:
        if w in text: scores["angry"] += 0.3
    for w in happy_words:
        if w in text: scores["happy"] += 0.3
    for w in sad_words:
        if w in text: scores["sad"] += 0.3
    for w in fearful_words:
        if w in text: scores["fearful"] += 0.3
    for w in frustrated:
        if w in text: scores["frustrated"] += 0.3

    total = sum(scores.values()) or 1
    scores = {k: min(1.0, v/total) for k, v in scores.items()}
    dominant = max(scores, key=scores.get)

    return {
        "dominant_emotion": dominant,
        "confidence": round(scores[dominant], 3),
        "scores": scores,
        "valence": VALENCE_MAP[dominant],
        "arousal": AROUSAL_MAP[dominant],
        "is_distress": dominant in ("angry", "fearful", "frustrated", "sad"),
    }

@app.post("/api/analyze/audio")
async def analyze_audio_emotion(audio_b64: str, session_id: str = "direct"):
    audio_bytes = base64.b64decode(audio_b64)
    return await detect_emotion(audio_bytes)

@app.get("/api/health")
async def health():
    return {"service": SERVICE_NAME, "status": "healthy", "timestamp": datetime.utcnow().isoformat() + "Z"}

@app.get("/metrics")
async def metrics():
    return Response(generate_latest(REGISTRY), media_type=CONTENT_TYPE_LATEST)

if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8003, workers=1)
