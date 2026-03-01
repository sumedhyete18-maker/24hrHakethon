"""
╔══════════════════════════════════════════════════════════════╗
║  llm-orchestrator-svc — The Brain                            ║
║                                                              ║
║  Orchestrates the full AI pipeline:                          ║
║  1. Assembles context from context-svc                       ║
║  2. Fetches emotion + fraud state                            ║
║  3. Adapts system prompt based on emotion/fraud/urgency      ║
║  4. Calls LLM (GPT-4o / Claude 3.5) with streaming          ║
║  5. Checks urgency-svc for escalation                        ║
║  6. Streams tokens back to caller                            ║
║                                                              ║
║  ENDPOINTS:                                                  ║
║  POST /api/respond              — Single-turn response       ║
║  POST /api/respond/stream       — SSE streaming response     ║
║  GET  /api/session/{id}/summary — Session summary            ║
╚══════════════════════════════════════════════════════════════╝
"""

import os, json, time, asyncio, logging
from datetime import datetime
from typing import AsyncGenerator, Optional

import uvicorn
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

# ─── Config ───────────────────────────────────────────────────
OPENAI_KEY       = os.getenv("OPENAI_API_KEY", "")
ANTHROPIC_KEY    = os.getenv("ANTHROPIC_API_KEY", "")
LLM_PRIMARY      = os.getenv("LLM_PRIMARY_MODEL", "gpt-4o")
LLM_FALLBACK     = os.getenv("LLM_FALLBACK_MODEL", "claude-3-5-sonnet-20241022")
LLM_TEMPERATURE  = float(os.getenv("LLM_TEMPERATURE", "0.7"))
LLM_MAX_TOKENS   = int(os.getenv("LLM_MAX_TOKENS", "1024"))
CONTEXT_SVC_URL  = os.getenv("CONTEXT_SVC_URL",  "http://context-svc:8005")
EMOTION_SVC_URL  = os.getenv("EMOTION_SVC_URL",  "http://emotion-svc:8003")
FRAUD_SVC_URL    = os.getenv("FRAUD_SVC_URL",    "http://fraud-svc:8004")
URGENCY_SVC_URL  = os.getenv("URGENCY_SVC_URL",  "http://urgency-escalation-svc:8007")
SERVICE_NAME     = os.getenv("SERVICE_NAME", "llm-orchestrator-svc")

logging.basicConfig(level=logging.INFO, format=f"[{SERVICE_NAME}] %(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# ─── Metrics ──────────────────────────────────────────────────
LLM_CALLS        = Counter("llm_calls_total", "LLM calls", ["model", "status"])
FIRST_TOKEN_TIME = Histogram("llm_first_token_ms", "First token latency", ["model"],
                              buckets=[100, 200, 300, 500, 700, 1000, 1500, 2000])
TOKENS_GENERATED = Counter("llm_tokens_generated_total", "Tokens generated", ["model"])
ESCALATIONS      = Counter("llm_escalations_total", "Escalation triggers")

# ─── Emotion → Tone Adapter ───────────────────────────────────
EMOTION_TONE_MAP = {
    "angry":      "The user is angry. Be calm, empathetic, and avoid defensive language. Acknowledge their frustration explicitly before responding.",
    "frustrated": "The user sounds frustrated. Be extra patient, clear, and solution-focused. Avoid jargon.",
    "fearful":    "The user seems anxious or scared. Be reassuring, warm, and provide clear next steps. Avoid uncertainty.",
    "sad":        "The user seems distressed. Lead with empathy, be gentle, and check if they need additional support.",
    "happy":      "The user is in a positive mood. Match their energy — be warm and engaged.",
    "surprised":  "The user seems surprised. Be clear and provide context to help them understand the situation.",
    "disgusted":  "The user seems unhappy with the situation. Acknowledge this and focus on solutions.",
    "neutral":    "The user is in a neutral state. Be professional and helpful.",
}

FRAUD_RISK_INSTRUCTIONS = {
    "LOW":      "",
    "ELEVATED": "\n⚠️ SECURITY NOTE: This session has elevated risk indicators. Do NOT provide account details, passwords, or sensitive PII. Gently suggest the user verify their identity through official channels.",
    "HIGH":     "\n🔴 HIGH RISK: Limit all sensitive information. Do not confirm account details. Guide user to official website or physical branch.",
    "CRITICAL": "\n🚨 CRITICAL RISK: Provide only generic information. Do not engage with specific requests. Politely redirect to in-person verification.",
}

LANGUAGE_SYSTEM_PROMPTS = {
    "en": "You are a helpful, professional AI voice assistant. ",
    "es": "Eres un asistente de voz de IA útil y profesional. Responde en español. ",
    "fr": "Vous êtes un assistant vocal IA utile et professionnel. Répondez en français. ",
    "de": "Sie sind ein hilfreicher, professioneller KI-Sprachassistent. Antworten Sie auf Deutsch. ",
    "zh": "您是一个有帮助的专业AI语音助手。请用中文回答。",
    "hi": "आप एक सहायक, पेशेवर AI वॉयस असिस्टेंट हैं। हिंदी में उत्तर दें।",
    "ar": "أنت مساعد صوتي ذكاء اصطناعي مفيد ومهني. أجب باللغة العربية.",
    "ja": "あなたは役立つプロフェッショナルなAI音声アシスタントです。日本語で回答してください。",
}

def build_system_prompt(emotion: str, fraud_level: str, language: str, context: dict) -> str:
    base    = LANGUAGE_SYSTEM_PROMPTS.get(language[:2], LANGUAGE_SYSTEM_PROMPTS["en"])
    tone    = EMOTION_TONE_MAP.get(emotion, EMOTION_TONE_MAP["neutral"])
    fraud   = FRAUD_RISK_INSTRUCTIONS.get(fraud_level, "")
    rules   = (
        "Keep responses concise (2-4 sentences for voice output). "
        "Speak naturally — your response will be spoken aloud. "
        "Avoid markdown, bullet points, or formatting. "
        "If you don't know something, say so clearly rather than guessing."
    )
    return f"{base}{tone}\n\n{rules}{fraud}"

# ─── LLM Streaming ────────────────────────────────────────────
async def stream_openai(messages: list, system: str) -> AsyncGenerator[str, None]:
    """Stream from OpenAI GPT-4o."""
    t0 = time.monotonic()
    first_token = True
    headers = {
        "Authorization": f"Bearer {OPENAI_KEY}",
        "Content-Type": "application/json",
    }
    payload = {
        "model": LLM_PRIMARY,
        "messages": [{"role": "system", "content": system}] + messages,
        "temperature": LLM_TEMPERATURE,
        "max_tokens": LLM_MAX_TOKENS,
        "stream": True,
    }
    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            async with client.stream("POST", "https://api.openai.com/v1/chat/completions",
                                     headers=headers, json=payload) as resp:
                resp.raise_for_status()
                async for line in resp.aiter_lines():
                    if not line.startswith("data: "):
                        continue
                    data = line[6:]
                    if data == "[DONE]":
                        break
                    try:
                        chunk = json.loads(data)
                        delta = chunk["choices"][0]["delta"].get("content", "")
                        if delta:
                            if first_token:
                                FIRST_TOKEN_TIME.labels(model=LLM_PRIMARY).observe(
                                    (time.monotonic() - t0) * 1000)
                                first_token = False
                            TOKENS_GENERATED.labels(model=LLM_PRIMARY).inc()
                            yield delta
                    except Exception:
                        continue
        LLM_CALLS.labels(model=LLM_PRIMARY, status="success").inc()
    except Exception as e:
        LLM_CALLS.labels(model=LLM_PRIMARY, status="error").inc()
        raise

async def stream_anthropic(messages: list, system: str) -> AsyncGenerator[str, None]:
    """Stream from Anthropic Claude (fallback)."""
    t0 = time.monotonic()
    first_token = True
    headers = {
        "x-api-key": ANTHROPIC_KEY,
        "anthropic-version": "2023-06-01",
        "content-type": "application/json",
    }
    payload = {
        "model": LLM_FALLBACK,
        "max_tokens": LLM_MAX_TOKENS,
        "system": system,
        "messages": messages,
        "stream": True,
    }
    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            async with client.stream("POST", "https://api.anthropic.com/v1/messages",
                                     headers=headers, json=payload) as resp:
                resp.raise_for_status()
                async for line in resp.aiter_lines():
                    if not line.startswith("data: "):
                        continue
                    try:
                        event = json.loads(line[6:])
                        if event.get("type") == "content_block_delta":
                            delta = event.get("delta", {}).get("text", "")
                            if delta:
                                if first_token:
                                    FIRST_TOKEN_TIME.labels(model=LLM_FALLBACK).observe(
                                        (time.monotonic() - t0) * 1000)
                                    first_token = False
                                TOKENS_GENERATED.labels(model=LLM_FALLBACK).inc()
                                yield delta
                    except Exception:
                        continue
        LLM_CALLS.labels(model=LLM_FALLBACK, status="success").inc()
    except Exception as e:
        LLM_CALLS.labels(model=LLM_FALLBACK, status="error").inc()
        raise

async def stream_llm(messages: list, system: str) -> AsyncGenerator[str, None]:
    """Try primary LLM, fall back to secondary."""
    if OPENAI_KEY:
        try:
            async for token in stream_openai(messages, system):
                yield token
            return
        except Exception as e:
            log.warning(f"OpenAI failed ({e}), falling back to Anthropic")
    if ANTHROPIC_KEY:
        async for token in stream_anthropic(messages, system):
            yield token
    else:
        raise RuntimeError("No LLM API key configured")

# ─── Orchestration ────────────────────────────────────────────
async def orchestrate(session_id: str, user_text: str, language: str = "en") -> AsyncGenerator[str, None]:
    """
    Full pipeline: context → emotion/fraud → prompt → LLM stream
    """
    # Parallel: fetch context + check urgency
    async with httpx.AsyncClient(timeout=5.0) as client:
        try:
            ctx_resp = await client.get(f"{CONTEXT_SVC_URL}/api/context/{session_id}/llm",
                                         params={"current_text": user_text})
            context = ctx_resp.json() if ctx_resp.status_code == 200 else {}
        except Exception:
            context = {}

    emotion_state = context.get("emotion_state", {})
    fraud_state   = context.get("fraud_state", {})

    emotion    = emotion_state.get("current", "neutral")
    fraud_level= fraud_state.get("level", "LOW")
    messages   = context.get("messages", [])

    # Check urgency (non-blocking — fire and forget if slow)
    urgency_score = 0.0
    try:
        async with httpx.AsyncClient(timeout=2.0) as client:
            ur = await client.post(f"{URGENCY_SVC_URL}/api/evaluate",
                                    json={"session_id": session_id, "text": user_text,
                                          "emotion": emotion, "fraud_level": fraud_level})
            if ur.status_code == 200:
                urgency_score = ur.json().get("urgency_score", 0.0)
                if ur.json().get("should_escalate"):
                    ESCALATIONS.inc()
                    yield f"[SYSTEM:ESCALATE:{session_id}]"  # Signal to caller
    except Exception:
        pass

    # Add current user message
    messages.append({"role": "user", "content": user_text})

    # Build adaptive system prompt
    system_prompt = build_system_prompt(emotion, fraud_level, language, context)

    # If CRITICAL fraud — override response
    if fraud_level == "CRITICAL":
        yield "I'm sorry, but I'm unable to process this request. For security reasons, please contact us through our official website or visit your nearest branch."
        return

    # Stream LLM response
    response_text = ""
    async for token in stream_llm(messages, system_prompt):
        response_text += token
        yield token

    # Background: store assistant turn in context
    asyncio.create_task(_store_assistant_turn(session_id, response_text, emotion, language))

async def _store_assistant_turn(session_id: str, text: str, emotion: str, language: str):
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            await client.post(f"{CONTEXT_SVC_URL}/api/context/{session_id}/turn",
                               json={"role": "assistant", "text": text,
                                     "metadata": {"emotion": emotion, "language": language}})
    except Exception as e:
        log.warning(f"Failed to store assistant turn: {e}")

# ─── App + Routes ─────────────────────────────────────────────
app = FastAPI(title="LLM Orchestrator Service", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

class RespondRequest(BaseModel):
    session_id: str
    text: str
    language: str = "en"

@app.post("/api/respond")
async def respond(req: RespondRequest):
    """Non-streaming: collect full response then return."""
    full_response = ""
    async for token in orchestrate(req.session_id, req.text, req.language):
        if not token.startswith("[SYSTEM:"):
            full_response += token
    return {"session_id": req.session_id, "response": full_response,
            "timestamp": datetime.utcnow().isoformat() + "Z"}

@app.post("/api/respond/stream")
async def respond_stream(req: RespondRequest):
    """Streaming SSE endpoint — first tokens arrive ~500ms."""
    async def event_stream():
        async for token in orchestrate(req.session_id, req.text, req.language):
            yield f"data: {json.dumps({'token': token})}\n\n"
        yield "data: [DONE]\n\n"

    return StreamingResponse(event_stream(), media_type="text/event-stream",
                              headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

@app.get("/api/session/{session_id}/summary")
async def session_summary(session_id: str):
    """Generate a session summary using the LLM."""
    async with httpx.AsyncClient(timeout=5.0) as client:
        ctx_resp = await client.get(f"{CONTEXT_SVC_URL}/api/context/{session_id}")
        if ctx_resp.status_code != 200:
            raise HTTPException(404, "Session not found")
        context = ctx_resp.json()

    turns = context.get("turns", [])
    if not turns:
        return {"summary": "No conversation to summarize.", "session_id": session_id}

    turn_text = "\n".join([f"{t['role'].upper()}: {t['text']}" for t in turns[-20:]])
    system = "You are a helpful assistant. Summarize the conversation below in 2-3 sentences."
    messages = [{"role": "user", "content": f"Conversation:\n{turn_text}\n\nSummary:"}]

    summary = ""
    async for token in stream_llm(messages, system):
        summary += token

    return {"summary": summary, "session_id": session_id, "turns_summarized": len(turns)}

@app.get("/api/health")
async def health():
    return {"service": SERVICE_NAME, "status": "healthy",
            "llm_primary": LLM_PRIMARY, "llm_fallback": LLM_FALLBACK,
            "timestamp": datetime.utcnow().isoformat() + "Z"}

@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8006, workers=2)
