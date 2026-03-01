"""
╔══════════════════════════════════════════════════════════════╗
║  context-svc — Contextual Conversation Memory Service        ║
║                                                              ║
║  HOT  (Redis):    Last N turns, emotion state, fraud score   ║
║  WARM (pgvector): Semantic embeddings, long-term memory       ║
║  COLD (S3):       Archived transcripts (not in this svc)     ║
║                                                              ║
║  ENDPOINTS:                                                  ║
║  GET  /api/context/{session_id}        — Fetch context       ║
║  PUT  /api/context/{session_id}        — Update context      ║
║  POST /api/context/{session_id}/turn   — Add a turn          ║
║  GET  /api/context/{session_id}/memory — Semantic search     ║
║  DELETE /api/session/{session_id}      — End session         ║
╚══════════════════════════════════════════════════════════════╝
"""

import os, json, time, asyncio, logging
from datetime import datetime
from typing import Optional, List, Dict, Any

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import redis.asyncio as aioredis
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

# ─── Config ───────────────────────────────────────────────────
REDIS_URL      = os.getenv("REDIS_URL", "redis://localhost:6379/0")
POSTGRES_HOST  = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT  = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB    = os.getenv("POSTGRES_DB", "voiceai")
POSTGRES_USER  = os.getenv("POSTGRES_USER", "voiceai")
POSTGRES_PASS  = os.getenv("POSTGRES_PASSWORD", "devpassword")
SESSION_TTL    = int(os.getenv("REDIS_SESSION_TTL", "3600"))
MAX_TURNS      = int(os.getenv("REDIS_MAX_TURNS", "20"))
SERVICE_NAME   = os.getenv("SERVICE_NAME", "context-svc")
PGVECTOR_DIM   = int(os.getenv("PGVECTOR_DIMENSIONS", "1536"))
OPENAI_KEY     = os.getenv("OPENAI_API_KEY", "")

logging.basicConfig(level=logging.INFO, format=f"[{SERVICE_NAME}] %(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─── Metrics ──────────────────────────────────────────────────
CONTEXT_READS  = Counter("context_reads_total", "Context reads")
CONTEXT_WRITES = Counter("context_writes_total", "Context writes")
CONTEXT_LATENCY= Histogram("context_latency_ms", "Latency ms", buckets=[1,2,5,10,25,50,100])

# ─── App ──────────────────────────────────────────────────────
app = FastAPI(title="Context Service", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

redis_client: Optional[aioredis.Redis] = None
pg_pool = None

@app.on_event("startup")
async def startup():
    global redis_client, pg_pool
    redis_client = await aioredis.from_url(REDIS_URL, encoding="utf-8", decode_responses=True)
    log.info(f"Redis connected: {REDIS_URL}")

    # Optional: pgvector connection
    try:
        import asyncpg
        pg_pool = await asyncpg.create_pool(
            host=POSTGRES_HOST, port=POSTGRES_PORT, database=POSTGRES_DB,
            user=POSTGRES_USER, password=POSTGRES_PASS, min_size=2, max_size=10,
        )
        # Ensure pgvector extension and table exist
        async with pg_pool.acquire() as conn:
            await conn.execute("CREATE EXTENSION IF NOT EXISTS vector;")
            await conn.execute(f"""
                CREATE TABLE IF NOT EXISTS conversation_embeddings (
                    id SERIAL PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    user_id TEXT,
                    turn_index INT,
                    text TEXT NOT NULL,
                    embedding vector({PGVECTOR_DIM}),
                    emotion TEXT,
                    timestamp TIMESTAMPTZ DEFAULT NOW()
                );
                CREATE INDEX IF NOT EXISTS idx_embeddings_session ON conversation_embeddings(session_id);
                CREATE INDEX IF NOT EXISTS idx_embeddings_user ON conversation_embeddings(user_id);
            """)
        log.info(f"pgvector connected: {POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}")
    except Exception as e:
        log.warning(f"pgvector not available: {e}. Semantic memory disabled.")

@app.on_event("shutdown")
async def shutdown():
    if redis_client:
        await redis_client.close()
    if pg_pool:
        await pg_pool.close()

# ─── Redis Key Helpers ────────────────────────────────────────
def session_key(session_id: str) -> str:   return f"session:{session_id}"
def turns_key(session_id: str) -> str:     return f"turns:{session_id}"
def emotion_key(session_id: str) -> str:   return f"emotion:{session_id}"
def fraud_key(session_id: str) -> str:     return f"fraud:{session_id}"

# ─── Embedding Helper ─────────────────────────────────────────
async def embed_text(text: str) -> Optional[List[float]]:
    """Get text embedding via OpenAI (returns None if unavailable)."""
    if not OPENAI_KEY:
        return None
    try:
        import httpx
        async with httpx.AsyncClient(timeout=5.0) as client:
            resp = await client.post(
                "https://api.openai.com/v1/embeddings",
                headers={"Authorization": f"Bearer {OPENAI_KEY}"},
                json={"model": "text-embedding-3-small", "input": text},
            )
            resp.raise_for_status()
            return resp.json()["data"][0]["embedding"]
    except Exception as e:
        log.warning(f"Embedding failed: {e}")
        return None

# ─── Context Operations ───────────────────────────────────────
async def get_session_context(session_id: str) -> dict:
    t0 = time.monotonic()
    CONTEXT_READS.inc()
    pipe = redis_client.pipeline()
    pipe.hgetall(session_key(session_id))
    pipe.lrange(turns_key(session_id), -MAX_TURNS, -1)
    pipe.hgetall(emotion_key(session_id))
    pipe.hgetall(fraud_key(session_id))
    results = await pipe.execute()

    session_meta, turns_raw, emotion_state, fraud_state = results
    turns = [json.loads(t) for t in turns_raw if t]

    CONTEXT_LATENCY.observe((time.monotonic() - t0) * 1000)
    return {
        "session_id":   session_id,
        "metadata":     session_meta or {},
        "turns":        turns,
        "turn_count":   len(turns),
        "emotion_state":emotion_state or {"current": "neutral", "history": "[]"},
        "fraud_state":  fraud_state or {"score": "0.0", "level": "LOW"},
        "retrieved_at": datetime.utcnow().isoformat() + "Z",
    }

async def add_turn(session_id: str, role: str, text: str, metadata: dict = None) -> dict:
    t0 = time.monotonic()
    CONTEXT_WRITES.inc()
    turn = {
        "role":      role,
        "text":      text,
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "metadata":  metadata or {},
    }
    pipe = redis_client.pipeline()
    pipe.rpush(turns_key(session_id), json.dumps(turn))
    pipe.ltrim(turns_key(session_id), -MAX_TURNS, -1)  # Keep last N turns
    pipe.expire(turns_key(session_id), SESSION_TTL)
    await pipe.execute()

    # Async: store embedding in pgvector
    if pg_pool and text.strip():
        asyncio.create_task(_store_embedding(session_id, text, turn))

    CONTEXT_LATENCY.observe((time.monotonic() - t0) * 1000)
    return turn

async def _store_embedding(session_id: str, text: str, turn: dict):
    """Background task: embed text and store in pgvector."""
    embedding = await embed_text(text)
    if embedding is None or pg_pool is None:
        return
    try:
        async with pg_pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO conversation_embeddings
                   (session_id, user_id, text, embedding, emotion, timestamp)
                   VALUES ($1, $2, $3, $4::vector, $5, $6)""",
                session_id,
                turn.get("metadata", {}).get("user_id", "anon"),
                text,
                str(embedding),
                turn.get("metadata", {}).get("emotion", "neutral"),
                datetime.utcnow(),
            )
    except Exception as e:
        log.warning(f"pgvector store failed: {e}")

async def semantic_search(session_id: str, query: str, top_k: int = 5) -> List[dict]:
    """Find semantically similar past turns using pgvector ANN search."""
    if not pg_pool:
        return []
    embedding = await embed_text(query)
    if not embedding:
        return []
    try:
        async with pg_pool.acquire() as conn:
            rows = await conn.fetch(
                """SELECT text, emotion, timestamp,
                          1 - (embedding <=> $1::vector) AS similarity
                   FROM conversation_embeddings
                   WHERE session_id = $2
                   ORDER BY embedding <=> $1::vector
                   LIMIT $3""",
                str(embedding), session_id, top_k
            )
        return [{"text": r["text"], "emotion": r["emotion"],
                 "similarity": round(float(r["similarity"]), 3),
                 "timestamp": str(r["timestamp"])} for r in rows]
    except Exception as e:
        log.warning(f"Semantic search failed: {e}")
        return []

async def build_llm_context(session_id: str, current_text: str) -> dict:
    """Assemble full context for LLM: recent turns + semantic memory + states."""
    ctx = await get_session_context(session_id)
    similar = await semantic_search(session_id, current_text, top_k=3)

    # Format turns as messages
    messages = [
        {"role": t["role"], "content": t["text"]}
        for t in ctx["turns"][-MAX_TURNS:]
    ]

    return {
        "session_id":      session_id,
        "messages":        messages,
        "semantic_memory": similar,
        "emotion_state":   ctx["emotion_state"],
        "fraud_state":     ctx["fraud_state"],
        "metadata":        ctx["metadata"],
    }

# ─── Pydantic Models ──────────────────────────────────────────
class TurnRequest(BaseModel):
    role: str = "user"
    text: str
    metadata: dict = {}

class EmotionUpdate(BaseModel):
    emotion: str
    confidence: float = 0.5
    valence: float = 0.0
    arousal: float = 0.0

class FraudUpdate(BaseModel):
    score: float
    level: str
    action: str

class SessionInit(BaseModel):
    user_id: str = "anonymous"
    language: str = "en"
    metadata: dict = {}

# ─── Routes ───────────────────────────────────────────────────
@app.post("/api/session/{session_id}")
async def init_session(session_id: str, req: SessionInit):
    meta = {"user_id": req.user_id, "language": req.language,
            "started_at": datetime.utcnow().isoformat() + "Z", **req.metadata}
    await redis_client.hset(session_key(session_id), mapping=meta)
    await redis_client.expire(session_key(session_id), SESSION_TTL)
    return {"session_id": session_id, "status": "created"}

@app.get("/api/context/{session_id}")
async def get_context(session_id: str):
    return await get_session_context(session_id)

@app.get("/api/context/{session_id}/llm")
async def get_llm_context(session_id: str, current_text: str = ""):
    return await build_llm_context(session_id, current_text)

@app.post("/api/context/{session_id}/turn")
async def add_turn_endpoint(session_id: str, req: TurnRequest):
    return await add_turn(session_id, req.role, req.text, req.metadata)

@app.put("/api/context/{session_id}/emotion")
async def update_emotion(session_id: str, req: EmotionUpdate):
    await redis_client.hset(emotion_key(session_id), mapping={
        "current": req.emotion, "confidence": str(req.confidence),
        "valence": str(req.valence), "arousal": str(req.arousal),
        "updated_at": datetime.utcnow().isoformat() + "Z",
    })
    await redis_client.expire(emotion_key(session_id), SESSION_TTL)
    return {"status": "updated"}

@app.put("/api/context/{session_id}/fraud")
async def update_fraud(session_id: str, req: FraudUpdate):
    await redis_client.hset(fraud_key(session_id), mapping={
        "score": str(req.score), "level": req.level, "action": req.action,
        "updated_at": datetime.utcnow().isoformat() + "Z",
    })
    await redis_client.expire(fraud_key(session_id), SESSION_TTL)
    return {"status": "updated"}

@app.get("/api/context/{session_id}/memory")
async def memory_search(session_id: str, q: str, k: int = 5):
    results = await semantic_search(session_id, q, top_k=k)
    return {"results": results, "count": len(results)}

@app.delete("/api/session/{session_id}")
async def end_session(session_id: str):
    keys = [session_key(session_id), turns_key(session_id),
            emotion_key(session_id), fraud_key(session_id)]
    await redis_client.delete(*keys)
    return {"session_id": session_id, "status": "deleted"}

@app.get("/api/health")
async def health():
    redis_ok = False
    try:
        await redis_client.ping()
        redis_ok = True
    except Exception:
        pass
    return {"service": SERVICE_NAME, "status": "healthy" if redis_ok else "degraded",
            "redis": redis_ok, "pgvector": pg_pool is not None,
            "timestamp": datetime.utcnow().isoformat() + "Z"}

@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8005, workers=2)
