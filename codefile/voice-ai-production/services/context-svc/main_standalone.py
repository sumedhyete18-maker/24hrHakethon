"""
╔══════════════════════════════════════════════════════════════╗
║  context-svc — Standalone Context Management Service         ║
║  Simplified version without Redis/PostgreSQL dependencies    ║
╚══════════════════════════════════════════════════════════════╝
"""

import os, json, time, asyncio, logging
from datetime import datetime, timedelta
from typing import Optional, Dict, List
from collections import defaultdict

import uvicorn
import numpy as np
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST, CollectorRegistry
from starlette.responses import Response

# ─── Config ───────────────────────────────────────────────────
SERVICE_NAME = os.getenv("SERVICE_NAME", "context-svc")
REDIS_SESSION_TTL = int(os.getenv("REDIS_SESSION_TTL", "3600"))
REDIS_MAX_TURNS = int(os.getenv("REDIS_MAX_TURNS", "20"))

logging.basicConfig(level=logging.INFO, format=f"[{SERVICE_NAME}] %(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─── Metrics ──────────────────────────────────────────────────
REGISTRY = CollectorRegistry()
SESSIONS_CREATED = Counter("sessions_created_total", "Total sessions created", registry=REGISTRY)
TURNS_STORED = Counter("turns_stored_total", "Total turns stored", registry=REGISTRY)
CONTEXT_LATENCY = Histogram("context_latency_ms", "Context operation latency", buckets=[5, 10, 25, 50, 100, 200], registry=REGISTRY)

# ─── App ──────────────────────────────────────────────────────
app = FastAPI(title="Context Service", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

# ─── In-Memory Storage ───────────────────────────────────────
# Simple in-memory storage for demonstration
sessions = {}
session_last_access = {}

def cleanup_expired_sessions():
    """Remove expired sessions."""
    current_time = time.time()
    expired_sessions = [
        session_id for session_id, last_access in session_last_access.items()
        if current_time - last_access > REDIS_SESSION_TTL
    ]
    for session_id in expired_sessions:
        sessions.pop(session_id, None)
        session_last_access.pop(session_id, None)
        log.info(f"Cleaned up expired session: {session_id}")

# ─── REST Endpoints ────────────────────────────────────────────
class SessionInit(BaseModel):
    user_id: str
    language: str = "en"
    metadata: Dict = {}

class TurnRequest(BaseModel):
    role: str  # "user" or "assistant"
    text: str
    metadata: Dict = {}

@app.post("/api/session/{session_id}")
async def init_session(session_id: str, session_data: SessionInit):
    """Initialize a new session."""
    t0 = time.monotonic()
    
    cleanup_expired_sessions()
    
    sessions[session_id] = {
        "session_id": session_id,
        "user_id": session_data.user_id,
        "language": session_data.language,
        "created_at": datetime.utcnow().isoformat() + "Z",
        "turns": [],
        "metadata": session_data.metadata,
        "turn_count": 0
    }
    session_last_access[session_id] = time.time()
    
    SESSIONS_CREATED.inc()
    latency_ms = (time.monotonic() - t0) * 1000
    CONTEXT_LATENCY.observe(latency_ms)
    
    log.info(f"Session initialized: {session_id} for user {session_data.user_id}")
    return {"status": "created", "session_id": session_id}

@app.post("/api/context/{session_id}/turn")
async def add_turn(session_id: str, turn: TurnRequest):
    """Add a turn to the session context."""
    t0 = time.monotonic()
    
    if session_id not in sessions:
        raise HTTPException(status_code=404, detail="Session not found")
    
    session = sessions[session_id]
    
    # Limit number of turns
    if len(session["turns"]) >= REDIS_MAX_TURNS:
        session["turns"] = session["turns"][-(REDIS_MAX_TURNS-1):]
    
    turn_data = {
        "role": turn.role,
        "text": turn.text,
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "metadata": turn.metadata
    }
    
    session["turns"].append(turn_data)
    session["turn_count"] = len(session["turns"])
    session_last_access[session_id] = time.time()
    
    TURNS_STORED.inc()
    latency_ms = (time.monotonic() - t0) * 1000
    CONTEXT_LATENCY.observe(latency_ms)
    
    log.info(f"Added turn to {session_id}: {turn.role} - {turn.text[:50]}...")
    return {"status": "added", "turn_count": session["turn_count"]}

@app.get("/api/context/{session_id}")
async def get_context(session_id: str):
    """Get the full context for a session."""
    t0 = time.monotonic()
    
    if session_id not in sessions:
        raise HTTPException(status_code=404, detail="Session not found")
    
    session = sessions[session_id]
    session_last_access[session_id] = time.time()
    
    latency_ms = (time.monotonic() - t0) * 1000
    CONTEXT_LATENCY.observe(latency_ms)
    
    return session

@app.get("/api/session/{session_id}")
async def get_session(session_id: str):
    """Get basic session info."""
    if session_id not in sessions:
        raise HTTPException(status_code=404, detail="Session not found")
    
    session = sessions[session_id]
    session_last_access[session_id] = time.time()
    
    return {
        "session_id": session["session_id"],
        "user_id": session["user_id"],
        "language": session["language"],
        "created_at": session["created_at"],
        "turn_count": session["turn_count"],
        "metadata": session["metadata"]
    }

@app.delete("/api/session/{session_id}")
async def delete_session(session_id: str):
    """Delete a session."""
    if session_id not in sessions:
        raise HTTPException(status_code=404, detail="Session not found")
    
    sessions.pop(session_id, None)
    session_last_access.pop(session_id, None)
    
    log.info(f"Deleted session: {session_id}")
    return {"status": "deleted", "session_id": session_id}

@app.get("/api/health")
async def health():
    """Health check endpoint."""
    return {
        "service": SERVICE_NAME,
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "active_sessions": len(sessions)
    }

@app.get("/metrics")
async def metrics():
    """Prometheus metrics endpoint."""
    return Response(generate_latest(REGISTRY), media_type=CONTENT_TYPE_LATEST)

@app.get("/api/sessions")
async def list_sessions():
    """List all active sessions."""
    cleanup_expired_sessions()
    return {
        "active_sessions": len(sessions),
        "sessions": list(sessions.keys())
    }

if __name__ == "__main__":
    uvicorn.run("main_standalone:app", host="0.0.0.0", port=8005, workers=1)
