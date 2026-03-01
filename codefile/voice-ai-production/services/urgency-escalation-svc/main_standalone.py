"""
╔════════════════════════════════════════════════════════════╗
║  urgency-escalation-svc — Standalone Urgency Service      ║
║  Simplified version without Redis dependencies              ║
╚════════════════════════════════════════════════════════════╝
"""

import os, json, time, asyncio, logging
from datetime import datetime
from typing import Optional, Dict, List
from collections import defaultdict

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST, CollectorRegistry
from starlette.responses import Response

# ─── Config ───────────────────────────────────────────────────
SERVICE_NAME = os.getenv("SERVICE_NAME", "urgency-escalation-svc")
URGENCY_THRESHOLD = float(os.getenv("URGENCY_THRESHOLD", "0.75"))
REDIS_SESSION_TTL = int(os.getenv("REDIS_SESSION_TTL", "3600"))

logging.basicConfig(level=logging.INFO, format=f"[{SERVICE_NAME}] %(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─── Metrics ──────────────────────────────────────────────────
REGISTRY = CollectorRegistry()
URGENCY_EVALUATIONS = Counter("urgency_evaluations_total", "Total urgency evaluations", registry=REGISTRY)
ESCALATIONS = Counter("escalations_total", "Total escalations triggered", registry=REGISTRY)
URGENCY_LATENCY = Histogram("urgency_latency_ms", "Urgency evaluation latency", buckets=[5, 10, 25, 50, 100, 200], registry=REGISTRY)

# ─── App ──────────────────────────────────────────────────────
app = FastAPI(title="Urgency Escalation Service", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

# ─── In-Memory Storage ───────────────────────────────────────
# Simple in-memory storage for demonstration
escalations = {}
session_history = defaultdict(list)

# ─── Urgency Evaluation Logic ────────────────────────────────
def calculate_urgency_score(
    text: str,
    emotion: str,
    emotion_confidence: float,
    fraud_level: str,
    turn_count: int,
    session_id: str
) -> Dict:
    """Calculate urgency score based on multiple factors."""
    
    urgency_score = 0.0
    reasons = []
    
    # 1. Emotion-based urgency
    high_urgency_emotions = ["angry", "fearful", "frustrated"]
    if emotion in high_urgency_emotions:
        emotion_weight = 0.4
        if emotion == "angry":
            urgency_score += 0.6 * emotion_weight
            reasons.append("Angry emotion detected")
        elif emotion == "fearful":
            urgency_score += 0.7 * emotion_weight
            reasons.append("Fearful emotion detected")
        elif emotion == "frustrated":
            urgency_score += 0.5 * emotion_weight
            reasons.append("Frustrated emotion detected")
    
    # 2. Text-based urgency keywords
    urgency_keywords = {
        "urgent": 0.3, "immediately": 0.3, "emergency": 0.4,
        "asap": 0.2, "right now": 0.3, "critical": 0.4,
        "transfer money": 0.5, "send money": 0.5, "wire": 0.4,
        "account locked": 0.3, "can't access": 0.2, "blocked": 0.3,
        "legal": 0.3, "lawsuit": 0.4, "police": 0.4,
        "suicide": 0.8, "kill myself": 0.8, "harm": 0.6
    }
    
    text_lower = text.lower()
    for keyword, weight in urgency_keywords.items():
        if keyword in text_lower:
            urgency_score += weight
            reasons.append(f"Urgency keyword: '{keyword}'")
    
    # 3. Fraud level urgency
    fraud_weights = {"LOW": 0.0, "ELEVATED": 0.3, "HIGH": 0.6}
    if fraud_level in fraud_weights:
        urgency_score += fraud_weights[fraud_level]
        if fraud_weights[fraud_level] > 0:
            reasons.append(f"Fraud risk level: {fraud_level}")
    
    # 4. Conversation length urgency
    if turn_count > 10:
        urgency_score += 0.2
        reasons.append("Long conversation (>10 turns)")
    elif turn_count > 5:
        urgency_score += 0.1
        reasons.append("Medium conversation (5-10 turns)")
    
    # 5. Emotion confidence boost
    if emotion_confidence > 0.8:
        urgency_score += 0.1
        reasons.append("High emotion confidence")
    
    # Cap at 1.0
    urgency_score = min(1.0, urgency_score)
    
    return {
        "urgency_score": round(urgency_score, 4),
        "should_escalate": urgency_score >= URGENCY_THRESHOLD,
        "recommended_action": get_recommended_action(urgency_score),
        "reasons": reasons,
        "threshold_used": URGENCY_THRESHOLD
    }

def get_recommended_action(urgency_score: float) -> str:
    """Get recommended action based on urgency score."""
    if urgency_score >= 0.8:
        return "IMMEDIATE_HUMAN_HANDOFF"
    elif urgency_score >= 0.6:
        return "PRIORITY_QUEUE"
    elif urgency_score >= 0.4:
        return "MONITOR_CLOSELY"
    else:
        return "NORMAL_HANDLING"

# ─── REST Endpoints ────────────────────────────────────────────
class UrgencyRequest(BaseModel):
    session_id: str
    text: str
    emotion: str
    emotion_confidence: float = 0.5
    fraud_level: str = "LOW"
    turn_count: int = 1

@app.post("/api/evaluate")
async def evaluate_urgency(req: UrgencyRequest):
    """Evaluate urgency of a conversation turn."""
    t0 = time.monotonic()
    
    # Store in session history
    session_history[req.session_id].append({
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "text": req.text,
        "emotion": req.emotion,
        "urgency_score": None  # Will be filled below
    })
    
    # Calculate urgency
    result = calculate_urgency_score(
        text=req.text,
        emotion=req.emotion,
        emotion_confidence=req.emotion_confidence,
        fraud_level=req.fraud_level,
        turn_count=req.turn_count,
        session_id=req.session_id
    )
    
    # Update session history with urgency score
    if session_history[req.session_id]:
        session_history[req.session_id][-1]["urgency_score"] = result["urgency_score"]
    
    # Record escalation if needed
    if result["should_escalate"]:
        escalation_record = {
            "session_id": req.session_id,
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "urgency_score": result["urgency_score"],
            "reasons": result["reasons"],
            "action": result["recommended_action"],
            "text": req.text[:100] + "..." if len(req.text) > 100 else req.text
        }
        escalations[req.session_id] = escalation_record
        ESCALATIONS.inc()
        log.warning(f"ESCALATION TRIGGERED for session {req.session_id}: {result['urgency_score']:.4f}")
    
    # Update metrics
    URGENCY_EVALUATIONS.inc()
    latency_ms = (time.monotonic() - t0) * 1000
    URGENCY_LATENCY.observe(latency_ms)
    
    log.info(f"Urgency evaluated for {req.session_id}: {result['urgency_score']:.4f} -> {result['recommended_action']}")
    
    return result

@app.get("/api/escalations/{session_id}")
async def get_escalations(session_id: str):
    """Get escalation history for a session."""
    if session_id in escalations:
        return escalations[session_id]
    else:
        return {"message": "No escalations found for this session"}

@app.get("/api/session/{session_id}/history")
async def get_session_history(session_id: str):
    """Get urgency evaluation history for a session."""
    return {
        "session_id": session_id,
        "history": session_history.get(session_id, []),
        "total_evaluations": len(session_history.get(session_id, []))
    }

@app.get("/api/escalations")
async def list_all_escalations():
    """List all escalations."""
    return {
        "total_escalations": len(escalations),
        "escalations": escalations
    }

@app.get("/api/health")
async def health():
    """Health check endpoint."""
    return {
        "service": SERVICE_NAME,
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "urgency_threshold": URGENCY_THRESHOLD,
        "active_sessions": len(session_history),
        "total_escalations": len(escalations)
    }

@app.get("/metrics")
async def metrics():
    """Prometheus metrics endpoint."""
    return Response(generate_latest(REGISTRY), media_type=CONTENT_TYPE_LATEST)

if __name__ == "__main__":
    uvicorn.run("main_standalone:app", host="0.0.0.0", port=8007, workers=1)
