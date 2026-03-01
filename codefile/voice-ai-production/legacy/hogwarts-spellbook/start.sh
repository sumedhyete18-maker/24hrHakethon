#!/bin/bash
# ╔══════════════════════════════════════════════════╗
# ║  🏰 Hogwarts Voice Spellbook — Quick Start 🏰   ║
# ╚══════════════════════════════════════════════════╝
set -e

echo ""
echo "╔══════════════════════════════════════════════════╗"
echo "║  🏰  Hogwarts Voice Spellbook — Setup  🏰        ║"
echo "╚══════════════════════════════════════════════════╝"
echo ""

# Check Python 3
if ! command -v python3 &>/dev/null; then
    echo "❌  Python 3 not found. Please install it first."
    exit 1
fi
echo "✅  Python $(python3 --version)"

# Create venv if not exists
if [ ! -d ".venv" ]; then
    echo "📦  Creating virtual enchantment environment..."
    python3 -m venv .venv
fi
source .venv/bin/activate

echo "🔮  Installing core dependencies..."
pip install --quiet --upgrade pip
pip install --quiet flask

echo "🔊  Installing TTS enchantments..."
pip install --quiet gTTS 2>/dev/null && echo "  ✅ gTTS installed" || \
pip install --quiet pyttsx3 2>/dev/null && echo "  ✅ pyttsx3 installed" || \
echo "  ⚠  No internet TTS available. Using espeak if installed."

echo "🎙️  Installing STT enchantments..."
pip install --quiet openai-whisper 2>/dev/null && echo "  ✅ Whisper installed" || \
pip install --quiet SpeechRecognition 2>/dev/null && echo "  ✅ SpeechRecognition installed" || \
echo "  ⚠  No STT library installed. Backend STT will be disabled."

# Check ffmpeg
if command -v ffmpeg &>/dev/null; then
    echo "✅  ffmpeg found"
else
    echo "⚠   ffmpeg not found. Install with: sudo apt install ffmpeg"
fi

echo ""
echo "╔══════════════════════════════════════════════════╗"
echo "║  🚀  Starting Hogwarts Voice Spellbook...        ║"
echo "║  Open: http://localhost:5000                     ║"
echo "╚══════════════════════════════════════════════════╝"
echo ""

python3 app.py
