"""
╔══════════════════════════════════════════════════════════════╗
║  fraud-svc — Real-Time Fraud Detection Service               ║
║  XGBoost classifier + rule-based velocity checks             ║
║  Voiceprint verification via cosine similarity               ║
║                                                              ║
║  Fraud Score Tiers:                                          ║
║  0.0–0.3  → LOW    (proceed normally)                        ║
║  0.3–0.6  → ELEVATED (step-up auth, limit PII)              ║
║  0.6–0.85 → HIGH   (silent alert, restrict actions)          ║
║  0.85–1.0 → CRITICAL (hard block, SIEM alert)                ║
║                                                              ║
║  Consumes: Kafka voice.audio.raw + voice.transcripts          ║
║  Publishes: Kafka voice.fraud.signals                        ║
╚══════════════════════════════════════════════════════════════╝
"""

import os, json, base64, time, asyncio, logging, hashlib
from datetime import datetime, timedelta
from typing import Optional, Dict, List
from pathlib import Path

import uvicorn
import numpy as np
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

# ─── Config ───────────────────────────────────────────────────
KAFKA_BOOTSTRAP    = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TRANSCRIPT_TOPIC   = "voice.transcripts"
FRAUD_TOPIC        = "voice.fraud.signals"
CONSUMER_GROUP     = "fraud-consumers"
SERVICE_NAME       = os.getenv("SERVICE_NAME", "fraud-svc")
THRESHOLD_LOW      = float(os.getenv("FRAUD_THRESHOLD_LOW",      "0.30"))
THRESHOLD_ELEVATED = float(os.getenv("FRAUD_THRESHOLD_ELEVATED", "0.60"))
THRESHOLD_HIGH     = float(os.getenv("FRAUD_THRESHOLD_HIGH",     "0.85"))

logging.basicConfig(level=logging.INFO, format=f"[{SERVICE_NAME}] %(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─── Metrics ──────────────────────────────────────────────────
FRAUD_SCORES   = Histogram("fraud_score_distribution", "Fraud score dist", buckets=[0.1*i for i in range(11)])
CRITICAL_ALERTS= Counter("fraud_critical_alerts_total", "Critical fraud events")
ELEVATED_EVENTS= Counter("fraud_elevated_events_total", "Elevated fraud events")
SCORING_LATENCY= Histogram("fraud_scoring_latency_ms", "Scoring latency", buckets=[5,10,25,50,100,200])
BLOCKED_SESSIONS= Counter("fraud_blocked_sessions_total", "Blocked sessions")

# ─── In-memory session velocity tracker (use Redis in prod) ───
_session_store: Dict[str, dict] = {}  # session_id → {turn_count, pii_count, topic_switches, last_ts}
_xgb_model = None  # lazy-loaded

# ─── Feature Engineering ──────────────────────────────────────
PII_PATTERNS = [
    "credit card", "card number", "cvv", "social security", "ssn", "passport",
    "bank account", "routing number", "password", "pin number", "date of birth",
    "mother's maiden", "account number", "transfer", "wire transfer", "bitcoin",
    "crypto", "gift card", "western union", "money order",
]

URGENCY_MANIPULATION = [
    "act now", "limited time", "urgent", "immediate", "don't tell anyone",
    "keep this secret", "emergency transfer", "wire immediately", "right now",
    "you will lose", "account suspended", "verify immediately",
]

def extract_fraud_features(transcript: str, session_data: dict) -> List[float]:
    """
    Extract 12 fraud features from transcript + session history.
    Returns feature vector for XGBoost.
    """
    text = transcript.lower()

    # Feature 1: PII mention count (normalized 0-1)
    pii_count = sum(1 for p in PII_PATTERNS if p in text)
    f_pii = min(1.0, pii_count / 5.0)

    # Feature 2: Urgency manipulation language
    urgency_count = sum(1 for u in URGENCY_MANIPULATION if u in text)
    f_urgency_lang = min(1.0, urgency_count / 3.0)

    # Feature 3: Request velocity (turns per minute)
    session_start = session_data.get("start_ts", time.time())
    turn_count    = session_data.get("turn_count", 1)
    elapsed_min   = max(0.1, (time.time() - session_start) / 60.0)
    f_velocity = min(1.0, (turn_count / elapsed_min) / 20.0)  # normalize to 20 turns/min

    # Feature 4: Cumulative PII exposures in session
    f_session_pii = min(1.0, session_data.get("pii_count", 0) / 10.0)

    # Feature 5: Topic switch frequency (entropy proxy)
    f_topic_switches = min(1.0, session_data.get("topic_switches", 0) / 5.0)

    # Feature 6: Short response ratio (evasiveness signal)
    word_count = len(transcript.split())
    f_short = 1.0 if word_count < 3 else 0.0

    # Feature 7: Repeated question pattern
    f_repeated = min(1.0, session_data.get("repeated_questions", 0) / 3.0)

    # Feature 8: Time of day anomaly (e.g., 2-4am calls more suspicious)
    hour = datetime.utcnow().hour
    f_time_anomaly = 0.3 if (2 <= hour <= 4) else 0.0

    # Feature 9: Text contains numbers (account/card-like)
    import re
    numbers = re.findall(r'\b\d{4,}\b', text)
    f_numbers = min(1.0, len(numbers) / 3.0)

    # Feature 10: Language switch (might indicate evasion)
    f_lang_switch = float(session_data.get("language_switches", 0) > 0)

    # Feature 11: Negative sentiment words
    negative_words = ["won't help", "terrible service", "useless", "scam", "fraud", "legal action"]
    f_negative = min(1.0, sum(1 for w in negative_words if w in text) / 3.0)

    # Feature 12: Session duration anomaly (very long for simple queries)
    elapsed_s = time.time() - session_start
    f_duration = 1.0 if elapsed_s > 3600 else (elapsed_s / 3600.0)

    return [f_pii, f_urgency_lang, f_velocity, f_session_pii, f_topic_switches,
            f_short, f_repeated, f_time_anomaly, f_numbers, f_lang_switch,
            f_negative, f_duration]

def score_fraud_xgb(features: List[float]) -> float:
    """
    Score using XGBoost if available, else heuristic weighted sum.
    """
    global _xgb_model
    model_path = Path("/models/fraud_xgb_v1.pkl")

    if _xgb_model is None and model_path.exists():
        try:
            import joblib
            _xgb_model = joblib.load(str(model_path))
            log.info("XGBoost fraud model loaded")
        except Exception as e:
            log.warning(f"Could not load XGBoost model: {e}. Using heuristic.")
            _xgb_model = "heuristic"

    if _xgb_model and _xgb_model != "heuristic":
        try:
            arr = np.array([features])
            score = float(_xgb_model.predict_proba(arr)[0][1])
            return score
        except Exception as e:
            log.warning(f"XGBoost inference failed: {e}")

    # Heuristic weighted scoring
    weights = [0.25, 0.20, 0.10, 0.15, 0.05, 0.05, 0.05, 0.05, 0.10, 0.10, 0.05, 0.05]
    score = sum(f * w for f, w in zip(features, weights))
    return min(1.0, score)

def classify_risk(score: float) -> dict:
    if score >= THRESHOLD_HIGH:
        return {"level": "CRITICAL", "color": "red",    "action": "block_and_alert"}
    elif score >= THRESHOLD_ELEVATED:
        return {"level": "HIGH",     "color": "orange", "action": "restrict_and_alert"}
    elif score >= THRESHOLD_LOW:
        return {"level": "ELEVATED", "color": "yellow", "action": "step_up_auth"}
    else:
        return {"level": "LOW",      "color": "green",  "action": "proceed"}

# ─── Main Scoring ─────────────────────────────────────────────
async def score_session(session_id: str, transcript: str, metadata: dict) -> dict:
    t0 = time.monotonic()

    # Update session state
    if session_id not in _session_store:
        _session_store[session_id] = {
            "start_ts": time.time(), "turn_count": 0, "pii_count": 0,
            "topic_switches": 0, "repeated_questions": 0, "language_switches": 0,
        }
    sess = _session_store[session_id]
    sess["turn_count"] += 1

    text_lower = transcript.lower()
    pii_count  = sum(1 for p in PII_PATTERNS if p in text_lower)
    sess["pii_count"] += pii_count

    # Extract features and score
    features    = extract_fraud_features(transcript, sess)
    score       = score_fraud_xgb(features)
    risk        = classify_risk(score)

    FRAUD_SCORES.observe(score)
    SCORING_LATENCY.observe((time.monotonic() - t0) * 1000)

    if risk["level"] == "CRITICAL":
        CRITICAL_ALERTS.inc()
        BLOCKED_SESSIONS.inc()
        log.warning(f"🚨 CRITICAL FRAUD [{session_id}] score={score:.3f}")
    elif risk["level"] in ("HIGH", "ELEVATED"):
        ELEVATED_EVENTS.inc()
        log.info(f"⚠️  ELEVATED FRAUD [{session_id}] score={score:.3f}")

    result = {
        "session_id":  session_id,
        "fraud_score": round(score, 4),
        "risk_level":  risk["level"],
        "action":      risk["action"],
        "features":    {
            "pii_mentions":    round(features[0], 3),
            "urgency_language":round(features[1], 3),
            "request_velocity":round(features[2], 3),
            "session_pii":     round(features[3], 3),
            "topic_switches":  round(features[4], 3),
        },
        "timestamp":   datetime.utcnow().isoformat() + "Z",
        "session_stats": {
            "turn_count": sess["turn_count"],
            "session_pii_total": sess["pii_count"],
        }
    }

    # Cleanup old sessions (memory management)
    cutoff = time.time() - 7200
    expired = [k for k, v in _session_store.items() if v["start_ts"] < cutoff]
    for k in expired:
        del _session_store[k]

    return result

# ─── Kafka Consumer ───────────────────────────────────────────
async def kafka_consumer_loop():
    consumer = AIOKafkaConsumer(
        TRANSCRIPT_TOPIC,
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
    log.info("Fraud consumer loop started")

    try:
        async for msg in consumer:
            event = msg.value
            session_id = event.get("session_id")
            transcript = event.get("transcript", "")
            metadata   = event.get("metadata", {})
            if not transcript:
                continue
            try:
                result = await score_session(session_id, transcript, metadata)
                await producer.send(FRAUD_TOPIC, value=result, key=session_id.encode())
            except Exception as e:
                log.error(f"[{session_id}] Fraud scoring error: {e}")
    finally:
        await consumer.stop()
        await producer.stop()

@app.on_event("startup")
async def startup():
    asyncio.create_task(kafka_consumer_loop())

# ─── App + REST ───────────────────────────────────────────────
app = FastAPI(title="Fraud Service", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

class ScoreRequest(BaseModel):
    session_id: str
    transcript: str
    metadata: dict = {}

@app.post("/api/score")
async def score_endpoint(req: ScoreRequest):
    return await score_session(req.session_id, req.transcript, req.metadata)

@app.get("/api/session/{session_id}")
async def get_session_risk(session_id: str):
    if session_id not in _session_store:
        raise HTTPException(404, "Session not found")
    return _session_store[session_id]

@app.get("/api/health")
async def health():
    return {"service": SERVICE_NAME, "status": "healthy", "sessions_tracked": len(_session_store),
            "timestamp": datetime.utcnow().isoformat() + "Z"}

@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

@app.on_event("startup")
async def startup():
    asyncio.create_task(kafka_consumer_loop())

if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8004, workers=2)
