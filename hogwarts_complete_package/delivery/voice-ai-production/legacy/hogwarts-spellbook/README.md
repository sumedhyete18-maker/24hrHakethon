# 🏰 Hogwarts Voice Spellbook v2.0

> A fully integrated Harry Potter-themed Speech-to-Text & Text-to-Speech web application.
> Flask backend + rich HTML5 frontend in a clean 2-file structure.

---

## 📁 Project Structure

```
hogwarts-voice-spellbook/
│
├── app.py               ← Flask backend (serves frontend + all API)
├── requirements.txt     ← Python dependencies
├── start.sh             ← One-command setup & start
├── README.md
│
├── frontend/
│   └── index.html       ← Full UI (served by Flask at http://localhost:5000)
│
├── scrolls/             ← Auto-created: saved transcripts (JSON)
├── audio_cache/         ← Auto-created: cached TTS MP3 files
└── uploads/             ← Auto-created: temporary audio uploads
```

---

## 🚀 Quick Start

```bash
# Option 1: One command
chmod +x start.sh && ./start.sh

# Option 2: Manual
pip install flask gTTS
python app.py
# → Open http://localhost:5000
```

---

## 🔮 Features

| Tab | Feature | Engine |
|-----|---------|--------|
| 🎙️ **Sonorus** | Record mic or upload audio → transcribe via Flask | Whisper / Google SR / Vosk |
| 📜 **Vox Animus** | Type text → generate and play MP3 | gTTS / pyttsx3 / espeak |
| 📚 **Archives** | Save, search, view, edit, speak, delete scrolls | Flask + JSON storage |
| 🧙 **Translate** | Convert text to Hogwarts Latin | Python logic |
| 🌐 **Browser Magic** | Real-time STT + TTS without backend | Web Speech API |
| ⚙️ **Admin** | Stats, health check, cache management | Flask |

---

## 🧪 API Reference

### Health
```
GET /api/health
```

### Speech → Text
```
POST /api/sonorus/transcribe
  Form: audio (file), language (str), model (str)
```

### Text → Speech
```
POST /api/vox-animus/speak
  JSON: { text, voice, rate, pitch, format:"base64"|"stream" }

GET /api/vox-animus/voices
```

### Scroll Archives
```
POST   /api/spell/save              { title, content, type, tags }
GET    /api/spell/scrolls           ?type=&tag=&q=&limit=
GET    /api/spell/scroll/<id>
PUT    /api/spell/scroll/<id>       { title?, content?, tags?, type? }
DELETE /api/spell/scroll/<id>
```

### Translator
```
POST /api/spell/translate           { text }
```

### Admin
```
GET    /api/admin/stats
DELETE /api/admin/clear-cache
```

---

## ⚙️ STT Engine Priority (auto-detected)

1. **whisper_cli** — `pip install openai-whisper` *(best, offline)*
2. **whisper_python** — same package, Python API
3. **speech_recognition** — `pip install SpeechRecognition` *(needs internet)*
4. **vosk** — `pip install vosk` *(offline, lightweight)*

## 🔊 TTS Engine Priority (auto-detected)

1. **gtts** — `pip install gTTS` *(needs internet, best quality)*
2. **pyttsx3** — `pip install pyttsx3` *(offline, system voices)*
3. **espeak** — `sudo apt install espeak` *(offline system)*
4. **festival** — `sudo apt install festival` *(offline system)*

---

## 🛠 Full Dependencies

```bash
# Minimum (core + internet TTS):
pip install flask gTTS

# Best experience (offline capable):
pip install flask openai-whisper gTTS pyttsx3

# Audio conversion (required for some STT engines):
sudo apt install ffmpeg       # Linux
brew install ffmpeg           # macOS
```

---

*🏰 Est. 993 A.D. — Hogwarts School of Witchcraft & Wizardry*
