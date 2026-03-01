#!/bin/bash
# ══════════════════════════════════════════════════════════════
#  Voice AI Production — Quick Start Script
# ══════════════════════════════════════════════════════════════

set -e

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
BLUE='\033[0;34m'
NC='\033[0m'

echo -e "${BLUE}"
echo "╔══════════════════════════════════════════════════════════════╗"
echo "║   🎙️  Voice AI Production — Starting Up                     ║"
echo "║   Emotion-Aware · Fraud-Scored · Multilingual · <2s latency ║"
echo "╚══════════════════════════════════════════════════════════════╝"
echo -e "${NC}"

# ─── Check prerequisites ────────────────────────────────────
echo -e "${YELLOW}Checking prerequisites...${NC}"

command -v docker >/dev/null 2>&1 || { echo -e "${RED}Docker not found. Install Docker Desktop.${NC}"; exit 1; }
command -v docker-compose >/dev/null 2>&1 || { echo -e "${RED}docker-compose not found.${NC}"; exit 1; }

echo -e "${GREEN}✓ Docker found${NC}"

# ─── Set up .env if missing ─────────────────────────────────
if [ ! -f .env ]; then
    echo -e "${YELLOW}Creating .env from .env.example...${NC}"
    cp .env.example .env
    echo -e "${YELLOW}⚠️  Please edit .env and add your API keys before running!${NC}"
    echo -e "${YELLOW}   Required: OPENAI_API_KEY or ANTHROPIC_API_KEY${NC}"
    echo -e "${YELLOW}   Optional: DEEPGRAM_API_KEY, ELEVENLABS_API_KEY${NC}"
    echo ""
    read -p "Press Enter to continue with default settings (no real AI calls)..."
fi

# ─── Pull and build ─────────────────────────────────────────
echo -e "${YELLOW}Building all service images...${NC}"
docker-compose build --parallel

# ─── Start infrastructure first ─────────────────────────────
echo -e "${YELLOW}Starting infrastructure (Redis, Postgres, Kafka)...${NC}"
docker-compose up -d redis postgres zookeeper kafka kafka-init
echo "Waiting for infrastructure to be ready..."
sleep 15

# ─── Start all services ──────────────────────────────────────
echo -e "${YELLOW}Starting all microservices...${NC}"
docker-compose up -d \
    audio-ingress-svc \
    stt-svc \
    emotion-svc \
    fraud-svc \
    context-svc \
    llm-orchestrator-svc \
    urgency-escalation-svc \
    tts-svc

# ─── Start monitoring ────────────────────────────────────────
echo -e "${YELLOW}Starting monitoring (Prometheus + Grafana)...${NC}"
docker-compose up -d prometheus grafana

sleep 5

# ─── Health checks ──────────────────────────────────────────
echo -e "${YELLOW}Running health checks...${NC}"
SERVICES=(
    "audio-ingress-svc:8001"
    "stt-svc:8002"
    "emotion-svc:8003"
    "fraud-svc:8004"
    "context-svc:8005"
    "llm-orchestrator-svc:8006"
    "urgency-escalation-svc:8007"
    "tts-svc:8008"
)

all_ok=true
for svc in "${SERVICES[@]}"; do
    name="${svc%%:*}"
    port="${svc##*:}"
    if curl -sf "http://localhost:${port}/api/health" > /dev/null 2>&1; then
        echo -e "${GREEN}  ✓ ${name} (port ${port})${NC}"
    else
        echo -e "${RED}  ✗ ${name} (port ${port}) — may still be starting${NC}"
        all_ok=false
    fi
done

echo ""
echo -e "${BLUE}╔══════════════════════════════════════════════════╗${NC}"
echo -e "${BLUE}║  🎙️  Voice AI Production is running!             ║${NC}"
echo -e "${BLUE}╠══════════════════════════════════════════════════╣${NC}"
echo -e "${BLUE}║  Services:                                        ║${NC}"
echo -e "${BLUE}║  Audio Ingress WS  ws://localhost:8001/ws/stream  ║${NC}"
echo -e "${BLUE}║  LLM Orchestrator  http://localhost:8006/docs      ║${NC}"
echo -e "${BLUE}║  TTS Service       http://localhost:8008/docs      ║${NC}"
echo -e "${BLUE}║                                                    ║${NC}"
echo -e "${BLUE}║  Monitoring:                                       ║${NC}"
echo -e "${BLUE}║  Prometheus        http://localhost:9090            ║${NC}"
echo -e "${BLUE}║  Grafana           http://localhost:3000            ║${NC}"
echo -e "${BLUE}║  (admin/admin)                                     ║${NC}"
echo -e "${BLUE}╠══════════════════════════════════════════════════╣${NC}"
echo -e "${BLUE}║  Legacy Hogwarts:  cd legacy/hogwarts-spellbook   ║${NC}"
echo -e "${BLUE}║                    python app.py                  ║${NC}"
echo -e "${BLUE}╚══════════════════════════════════════════════════╝${NC}"

echo ""
echo -e "Stop all services: ${YELLOW}docker-compose down${NC}"
echo -e "View logs:         ${YELLOW}docker-compose logs -f [service-name]${NC}"
echo -e "API docs:          ${YELLOW}http://localhost:8006/docs${NC}"
