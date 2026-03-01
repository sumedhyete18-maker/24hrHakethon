"""
╔══════════════════════════════════════════════════════════════╗
║  urgency-escalation-svc — Real-Time Urgency Engine          ║
║                                                              ║
║  Combines rule-based signals + ML scoring to decide when    ║
║  to escalate to a human agent or trigger alerts              ║
║                                                              ║
║  Urgency Signals:                                            ║
║  - High-distress emotion (fear, anger > 0.7)                 ║
║  - Safety keywords (medical emergency, self-harm, etc.)      ║
║  - Fraud risk >= HIGH                                        ║
║  - Repeated failed interactions (> 3 turns with no resolution)
║  - Explicit request for human agent                          ║
╚══════════════════════════════════════════════════════════════╝
"""

import os, json, time, asyncio, logging
from datetime import datetime
from typing import Optional

import uvicorn
import httpx
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

KAFKA_BOOTSTRAP    = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
ESCALATION_WEBHOOK = os.getenv("URGENCY_ESCALATION_WEBHOOK", "")
URGENCY_THRESHOLD  = float(os.getenv("URGENCY_THRESHOLD", "0.75"))
REDIS_URL          = os.getenv("REDIS_URL", "redis://localhost:6379/0")
SERVICE_NAME       = os.getenv("SERVICE_NAME", "urgency-escalation-svc")

logging.basicConfig(level=logging.INFO, format=f"[{SERVICE_NAME}] %(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

ESCALATIONS_FIRED = Counter("urgency_escalations_total", "Escalations triggered", ["reason"])
URGENCY_SCORES    = Counter("urgency_evaluations_total", "Evaluations done")
ESCALATION_TIME   = Histogram("urgency_decision_latency_ms", "Decision latency",
                               buckets=[5, 10, 25, 50, 100, 200])

# ─── Keyword Lists ────────────────────────────────────────────
SAFETY_CRITICAL = [
    "heart attack", "can't breathe", "emergency", "call 911", "dying",
    "chest pain", "stroke", "unconscious", "suicide", "kill myself",
    "self harm", "overdose", "can't stop bleeding", "fire", "explosion",
]
HUMAN_REQUEST = [
    "speak to a human", "talk to a person", "human agent", "real person",
    "transfer me", "escalate", "supervisor", "manager", "representative",
    "i want to talk to someone", "connect me to",
]
LEGAL_THREAT = [
    "lawyer", "attorney", "lawsuit", "sue you", "legal action",
    "report you", "complaint", "ombudsman", "regulator",
]
FINANCIAL_DISTRESS = [
    "losing my home", "can't afford", "eviction", "bankruptcy",
    "lost my job", "no money", "can't pay", "debt collector",
]

def compute_urgency(text: str, emotion: str, emotion_confidence: float,
                    fraud_level: str, turn_count: int,
                    unresolved_turns: int = 0) -> dict:
    """
    Multi-signal urgency scoring.
    Returns score 0-1 and reasoning.
    """
    text_lower = text.lower()
    score = 0.0
    reasons = []

    # Signal 1: Safety-critical keywords (instant escalation)
    for kw in SAFETY_CRITICAL:
        if kw in text_lower:
            score = max(score, 0.95)
            reasons.append(f"safety_keyword:{kw}")
            break

    # Signal 2: Explicit human request
    for kw in HUMAN_REQUEST:
        if kw in text_lower:
            score = max(score, 0.85)
            reasons.append("human_requested")
            break

    # Signal 3: Emotion-based urgency
    high_distress = emotion in ("angry", "fearful", "frustrated") and emotion_confidence > 0.6
    if high_distress:
        boost = 0.3 * emotion_confidence
        score = max(score, boost)
        reasons.append(f"high_distress_emotion:{emotion}")

    # Signal 4: Fraud level
    fraud_boost = {"CRITICAL": 0.90, "HIGH": 0.70, "ELEVATED": 0.40, "LOW": 0.0}
    fb = fraud_boost.get(fraud_level, 0.0)
    if fb > 0:
        score = max(score, fb)
        reasons.append(f"fraud_level:{fraud_level}")

    # Signal 5: Legal threat
    for kw in LEGAL_THREAT:
        if kw in text_lower:
            score = max(score, 0.75)
            reasons.append("legal_threat")
            break

    # Signal 6: Financial distress
    for kw in FINANCIAL_DISTRESS:
        if kw in text_lower:
            score = max(score, 0.65)
            reasons.append("financial_distress")
            break

    # Signal 7: Repeated unresolved turns
    if unresolved_turns >= 3:
        boost = min(0.5, unresolved_turns * 0.1)
        score = max(score, boost)
        reasons.append(f"repeated_unresolved:{unresolved_turns}")

    # Signal 8: Very long session with distress
    if turn_count > 20 and high_distress:
        score = min(1.0, score + 0.1)
        reasons.append("long_session_with_distress")

    should_escalate = score >= URGENCY_THRESHOLD

    return {
        "urgency_score":    round(score, 4),
        "should_escalate":  should_escalate,
        "reasons":          reasons,
        "recommended_action": _recommend_action(score, reasons),
    }

def _recommend_action(score: float, reasons: list) -> str:
    if any("safety_keyword" in r for r in reasons):
        return "IMMEDIATE_ESCALATE_EMERGENCY"
    if score >= 0.90:
        return "IMMEDIATE_ESCALATE_HUMAN"
    if score >= 0.75:
        return "ESCALATE_QUEUE_HUMAN"
    if score >= 0.60:
        return "OFFER_HUMAN_OPTION"
    if score >= 0.40:
        return "INCREASE_EMPATHY_LEVEL"
    return "CONTINUE_AI"

async def fire_escalation_webhook(session_id: str, result: dict, text: str):
    """Notify human agent system via webhook."""
    if not ESCALATION_WEBHOOK:
        log.info(f"[{session_id}] ESCALATION (no webhook configured): {result['recommended_action']}")
        return
    try:
        payload = {
            "session_id":    session_id,
            "timestamp":     datetime.utcnow().isoformat() + "Z",
            "urgency_score": result["urgency_score"],
            "action":        result["recommended_action"],
            "reasons":       result["reasons"],
            "last_text":     text[:200],
        }
        async with httpx.AsyncClient(timeout=5.0) as client:
            await client.post(ESCALATION_WEBHOOK, json=payload)
        log.info(f"[{session_id}] Escalation webhook fired: {result['recommended_action']}")
    except Exception as e:
        log.error(f"[{session_id}] Escalation webhook failed: {e}")

# ─── App ──────────────────────────────────────────────────────
app = FastAPI(title="Urgency Escalation Service", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

class EvaluateRequest(BaseModel):
    session_id: str
    text: str
    emotion: str = "neutral"
    emotion_confidence: float = 0.5
    fraud_level: str = "LOW"
    turn_count: int = 1
    unresolved_turns: int = 0

@app.post("/api/evaluate")
async def evaluate(req: EvaluateRequest):
    t0 = time.monotonic()
    result = compute_urgency(
        text=req.text,
        emotion=req.emotion,
        emotion_confidence=req.emotion_confidence,
        fraud_level=req.fraud_level,
        turn_count=req.turn_count,
        unresolved_turns=req.unresolved_turns,
    )
    URGENCY_SCORES.inc()
    ESCALATION_TIME.observe((time.monotonic() - t0) * 1000)

    if result["should_escalate"]:
        for reason in result["reasons"]:
            ESCALATIONS_FIRED.labels(reason=reason.split(":")[0]).inc()
        asyncio.create_task(fire_escalation_webhook(req.session_id, result, req.text))

    log.info(f"[{req.session_id}] Urgency={result['urgency_score']:.3f} action={result['recommended_action']}")
    return {**result, "session_id": req.session_id, "timestamp": datetime.utcnow().isoformat() + "Z"}

@app.get("/api/health")
async def health():
    return {"service": SERVICE_NAME, "status": "healthy",
            "urgency_threshold": URGENCY_THRESHOLD,
            "webhook_configured": bool(ESCALATION_WEBHOOK),
            "timestamp": datetime.utcnow().isoformat() + "Z"}

@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8007, workers=2)
