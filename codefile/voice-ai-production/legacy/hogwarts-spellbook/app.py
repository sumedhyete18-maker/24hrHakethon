"""
╔══════════════════════════════════════════════════════════════╗
║        🏰  HOGWARTS VOICE SPELLBOOK  🏰                     ║
║        Flask Backend — Fully Integrated                      ║
║        Enchanted by the Department of Mysteries              ║
╠══════════════════════════════════════════════════════════════╣
║  ROUTES:                                                     ║
║  GET    /                           — Serve index.html       ║
║  GET    /api/health                 — Health check           ║
║  POST   /api/sonorus/transcribe     — Audio → Text (STT)     ║
║  POST   /api/vox-animus/speak       — Text → Audio (TTS)     ║
║  GET    /api/vox-animus/voices      — List TTS voices        ║
║  POST   /api/spell/save             — Save scroll            ║
║  GET    /api/spell/scrolls          — List all scrolls       ║
║  GET    /api/spell/scroll/<id>      — Get single scroll      ║
║  PUT    /api/spell/scroll/<id>      — Update scroll          ║
║  DELETE /api/spell/scroll/<id>      — Delete scroll          ║
║  POST   /api/spell/translate        — Hogwarts translator    ║
║  GET    /api/admin/stats            — Server statistics      ║
║  DELETE /api/admin/clear-cache      — Clear audio cache      ║
║                                                               ║
║  🌐 SOCIAL MEDIA INTEGRATIONS:                               ║
║  GET    /api/social/platforms       — Get supported platforms║
║  GET    /api/social/config           — Get configuration      ║
║  POST   /api/social/config/<platform> — Configure platform    ║
║  POST   /api/social/send             — Send message           ║
║  POST   /api/social/send-translated  — Send translated msg    ║
║  POST   /api/social/send-voice       — Send voice note        ║
║  POST   /api/social/broadcast        — Broadcast to multiple  ║
║  GET    /api/social/templates        — Message templates      ║
╚══════════════════════════════════════════════════════════════╝

SETUP:
  pip install flask flask-cors
  # For TTS (pick one):
  pip install gTTS          # needs internet, best quality
  pip install pyttsx3       # offline
  # For STT (pick one):
  pip install openai-whisper  # best, works offline after download
  pip install SpeechRecognition  # uses Google, needs internet
  # Audio conversion:
  sudo apt install ffmpeg   # or brew install ffmpeg

RUN:
  python app.py
  # Open http://localhost:5000 in your browser
"""

import os, sys, json, uuid, time, base64, hashlib, logging, subprocess
from datetime import datetime
from pathlib import Path
from flask import Flask, request, jsonify, send_file, Response, send_from_directory

# Import social media integrations
from social_routes import init_social_routes

# ──────────────────────────────────────────────────────────────
# App Setup
# ──────────────────────────────────────────────────────────────
BASE_DIR     = Path(__file__).parent
FRONTEND_DIR = BASE_DIR / "frontend"
SCROLLS_DIR  = BASE_DIR / "scrolls"
CACHE_DIR    = BASE_DIR / "audio_cache"
UPLOAD_DIR   = BASE_DIR / "uploads"

for d in [SCROLLS_DIR, CACHE_DIR, UPLOAD_DIR, FRONTEND_DIR]:
    d.mkdir(exist_ok=True)

app = Flask(__name__, static_folder=str(FRONTEND_DIR), static_url_path="")

logging.basicConfig(
    level=logging.INFO,
    format="[HOGWARTS] %(asctime)s — %(levelname)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
log = logging.getLogger(__name__)

# ──────────────────────────────────────────────────────────────
# Initialize Social Media Routes
# ──────────────────────────────────────────────────────────────
try:
    init_social_routes(app)
    log.info("🌐 Social media integrations initialized successfully")
except Exception as e:
    log.warning(f"⚠️  Could not initialize social media routes: {e}")


# ──────────────────────────────────────────────────────────────
# CORS (manual — avoids flask-cors dependency)
# ──────────────────────────────────────────────────────────────
@app.after_request
def add_cors(r):
    r.headers["Access-Control-Allow-Origin"]  = "*"
    r.headers["Access-Control-Allow-Methods"] = "GET, POST, PUT, DELETE, OPTIONS"
    r.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization"
    return r

@app.before_request
def handle_options():
    if request.method == "OPTIONS":
        return Response(status=204, headers={
            "Access-Control-Allow-Origin":  "*",
            "Access-Control-Allow-Methods": "GET, POST, PUT, DELETE, OPTIONS",
            "Access-Control-Allow-Headers": "Content-Type",
        })


# ──────────────────────────────────────────────────────────────
# Serve Frontend
# ──────────────────────────────────────────────────────────────
@app.route("/")
def index():
    return send_from_directory(FRONTEND_DIR, "index.html")

@app.route("/social")
def social_media():
    return send_from_directory(FRONTEND_DIR, "social-media.html")

@app.route("/<path:path>")
def static_files(path):
    try:
        return send_from_directory(FRONTEND_DIR, path)
    except Exception:
        return send_from_directory(FRONTEND_DIR, "index.html")


# ──────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────
def ok(data, msg="Spell cast successfully", code=200):
    return jsonify({"status": "success", "message": msg, "data": data}), code

def err(msg, code=400):
    log.error(f"Spell failed [{code}]: {msg}")
    return jsonify({"status": "error", "message": msg, "data": None}), code


# ──────────────────────────────────────────────────────────────
# Engine Auto-Detection
# ──────────────────────────────────────────────────────────────
def detect_stt():
    for name, check in [
        ("whisper_cli",    lambda: subprocess.run(["whisper","--help"], capture_output=True, timeout=3).returncode == 0),
        ("whisper_python", lambda: __import__("whisper") and True),
        ("speech_recognition", lambda: __import__("speech_recognition") and True),
        ("vosk",           lambda: __import__("vosk") and True),
    ]:
        try:
            if check(): return name
        except Exception:
            pass
    return "none"

def detect_tts():
    for name, check in [
        ("gtts",     lambda: __import__("gtts") and True),
        ("pyttsx3",  lambda: __import__("pyttsx3") and True),
        ("espeak",   lambda: subprocess.run(["espeak","--version"], capture_output=True, timeout=3).returncode == 0),
        ("festival", lambda: subprocess.run(["festival","--version"], capture_output=True, timeout=3).returncode == 0),
    ]:
        try:
            if check(): return name
        except Exception:
            pass
    return "none"

STT_ENGINE = detect_stt()
TTS_ENGINE = detect_tts()
log.info(f"STT engine: {STT_ENGINE} | TTS engine: {TTS_ENGINE}")


# ══════════════════════════════════════════════════════════════
# ROUTE: Health Check
# ══════════════════════════════════════════════════════════════
@app.route("/api/health")
def health():
    return ok({
        "server":         "Hogwarts Voice Spellbook",
        "version":        "2.0.0",
        "timestamp":      datetime.utcnow().isoformat() + "Z",
        "engines":        {"stt": STT_ENGINE, "tts": TTS_ENGINE},
        "scrolls_count":  len(list(SCROLLS_DIR.glob("*.json"))),
        "cache_files":    len(list(CACHE_DIR.glob("*.mp3"))),
        "python":         sys.version.split()[0],
        "status":         "🏰 All enchantments operational",
    }, "Server alive and enchanted")


# ══════════════════════════════════════════════════════════════
# ROUTE: Speech-to-Text  (POST /api/sonorus/transcribe)
# ══════════════════════════════════════════════════════════════
@app.route("/api/sonorus/transcribe", methods=["POST"])
def transcribe():
    """
    Multipart form-data:
      audio    : audio file (webm / wav / mp3 / ogg / m4a)
      language : language code, default en-US
      model    : whisper model size, default base
    """
    if "audio" not in request.files:
        return err("No audio provided — attach 'audio' field")
    f = request.files["audio"]
    if not f.filename:
        return err("Empty audio filename")

    lang  = request.form.get("language", "en-US")
    model = request.form.get("model",    "base")
    ext   = Path(f.filename).suffix or ".webm"
    tmp   = UPLOAD_DIR / f"rec_{uuid.uuid4().hex}{ext}"
    f.save(tmp)
    log.info(f"Audio saved: {tmp.name} ({tmp.stat().st_size} bytes)")

    t0 = time.time()
    try:
        text = ""
        conf = None

        if   STT_ENGINE == "whisper_cli":
            text = _stt_whisper_cli(tmp, lang, model)
        elif STT_ENGINE == "whisper_python":
            text = _stt_whisper_py(tmp, model)
        elif STT_ENGINE == "speech_recognition":
            text, conf = _stt_sr(tmp, lang)
        elif STT_ENGINE == "vosk":
            text = _stt_vosk(tmp)
        else:
            return err("No STT engine installed.\n"
                       "Run: pip install openai-whisper\n"
                       "Or:  pip install SpeechRecognition", 501)

        ms = int((time.time() - t0) * 1000)
        log.info(f"Transcribed in {ms}ms: {text[:80]!r}")
        return ok({
            "transcript":  text.strip(),
            "confidence":  conf,
            "duration_ms": ms,
            "engine":      STT_ENGINE,
            "language":    lang,
            "word_count":  len(text.split()),
        }, "Sonorus cast — words captured from the ether")

    except Exception as e:
        log.exception("STT error")
        return err(f"Transcription failed: {e}")
    finally:
        tmp.unlink(missing_ok=True)


def _stt_whisper_cli(path, lang, model):
    out = UPLOAD_DIR / "w_out"
    out.mkdir(exist_ok=True)
    r = subprocess.run(
        ["whisper", str(path), "--model", model,
         "--language", lang.split("-")[0],
         "--output_dir", str(out), "--output_format", "txt", "--fp16", "False"],
        capture_output=True, text=True, timeout=180
    )
    if r.returncode != 0: raise RuntimeError(r.stderr)
    tf = out / (path.stem + ".txt")
    t  = tf.read_text("utf-8").strip()
    tf.unlink(missing_ok=True)
    return t

def _stt_whisper_py(path, model):
    import whisper
    m = whisper.load_model(model)
    return m.transcribe(str(path))["text"]

def _stt_sr(path, lang):
    import speech_recognition as sr
    rec = sr.Recognizer()
    wav = path.with_suffix(".wav")
    if path.suffix.lower() != ".wav":
        subprocess.run(["ffmpeg","-y","-i",str(path),str(wav)], capture_output=True, timeout=30)
    else:
        wav = path
    with sr.AudioFile(str(wav)) as src:
        audio = rec.record(src)
    try:
        return rec.recognize_google(audio, language=lang), 0.95
    except sr.UnknownValueError:
        return "", 0.0

def _stt_vosk(path):
    import vosk, wave, json as js
    wav = path.with_suffix(".wav")
    subprocess.run(
        ["ffmpeg","-y","-i",str(path),"-ar","16000","-ac","1",str(wav)],
        capture_output=True, timeout=30
    )
    mdl = vosk.Model(lang="en-us")
    wf  = wave.open(str(wav), "rb")
    rec = vosk.KaldiRecognizer(mdl, wf.getframerate())
    out = []
    while True:
        data = wf.readframes(4000)
        if not data: break
        if rec.AcceptWaveform(data): out.append(js.loads(rec.Result())["text"])
    out.append(js.loads(rec.FinalResult())["text"])
    return " ".join(x for x in out if x).strip()


# ══════════════════════════════════════════════════════════════
# ROUTE: Text-to-Speech  (POST /api/vox-animus/speak)
# ══════════════════════════════════════════════════════════════
@app.route("/api/vox-animus/speak", methods=["POST"])
def speak():
    """
    JSON body:
      text   : string (required, max 5000 chars)
      voice  : language/voice id (default "en")
      rate   : float 0.5–2.0 (default 1.0)
      pitch  : float 0.5–2.0 (default 1.0)
      format : "base64" | "stream"  (default "base64")
    """
    body  = request.get_json(silent=True) or {}
    text  = body.get("text",   "").strip()
    voice = body.get("voice",  "en")
    rate  = float(body.get("rate",  1.0))
    pitch = float(body.get("pitch", 1.0))
    fmt   = body.get("format", "base64").lower()

    if not text:
        return err("Empty scroll — write something first")
    if len(text) > 5000:
        return err("Exceeds 5000 chars — Dumbledore himself was more concise")

    ckey  = hashlib.md5(f"{text}{voice}{rate}{pitch}".encode()).hexdigest()
    cfile = CACHE_DIR / f"{ckey}.mp3"

    try:
        if not cfile.exists():
            if   TTS_ENGINE == "gtts":    _tts_gtts(text, voice, cfile)
            elif TTS_ENGINE == "pyttsx3": _tts_pyttsx3(text, rate, cfile)
            elif TTS_ENGINE == "espeak":  _tts_espeak(text, voice, rate, pitch, cfile)
            elif TTS_ENGINE == "festival":_tts_festival(text, cfile)
            else:
                return err("No TTS engine installed.\n"
                           "Run: pip install gTTS\n"
                           "Or:  pip install pyttsx3", 501)

        if fmt == "stream":
            return send_file(str(cfile), mimetype="audio/mpeg",
                             download_name="hogwarts_voice.mp3")

        b64 = base64.b64encode(cfile.read_bytes()).decode()
        return ok({
            "audio_base64": b64,
            "format":       "mp3",
            "engine":       TTS_ENGINE,
            "cached":       True,
            "char_count":   len(text),
            "size_bytes":   cfile.stat().st_size,
        }, "Vox Animus cast — voice conjured")

    except Exception as e:
        log.exception("TTS error")
        return err(f"TTS failed: {e}")


def _tts_gtts(text, lang, out):
    from gtts import gTTS
    gTTS(text=text, lang=lang[:2], slow=False).save(str(out))

def _tts_pyttsx3(text, rate, out):
    import pyttsx3
    eng = pyttsx3.init()
    eng.setProperty("rate", int(200 * rate))
    wav = out.with_suffix(".wav")
    eng.save_to_file(text, str(wav))
    eng.runAndWait(); eng.stop()
    try:
        subprocess.run(["ffmpeg","-y","-i",str(wav),str(out)], capture_output=True, timeout=30)
        wav.unlink(missing_ok=True)
    except Exception:
        out = wav  # fallback to wav

def _tts_espeak(text, lang, rate, pitch, out):
    wav = out.with_suffix(".wav")
    r = subprocess.run(
        ["espeak","-v",lang[:2],"-s",str(int(175*rate)),"-p",str(int(50*pitch)),"-w",str(wav), text],
        capture_output=True, timeout=30
    )
    if r.returncode != 0: raise RuntimeError(r.stderr.decode())
    subprocess.run(["ffmpeg","-y","-i",str(wav),str(out)], capture_output=True, timeout=30)
    wav.unlink(missing_ok=True)

def _tts_festival(text, out):
    wav = out.with_suffix(".wav")
    subprocess.run(f'echo "{text}" | festival --tts --otype riff --output {wav}',
                   shell=True, capture_output=True, timeout=30)
    subprocess.run(["ffmpeg","-y","-i",str(wav),str(out)], capture_output=True, timeout=30)
    wav.unlink(missing_ok=True)


# ══════════════════════════════════════════════════════════════
# ROUTE: List Voices  (GET /api/vox-animus/voices)
# ══════════════════════════════════════════════════════════════
@app.route("/api/vox-animus/voices")
def list_voices():
    if TTS_ENGINE == "gtts":
        voices = [
            {"id":"en",    "name":"English — Dumbledore's Tongue"},
            {"id":"en-uk", "name":"British English — Hogwarts Accent"},
            {"id":"en-au", "name":"Australian — Quidditch Commentary"},
            {"id":"fr",    "name":"French — Beauxbatons Dialect"},
            {"id":"de",    "name":"German — Durmstrang Tongue"},
            {"id":"es",    "name":"Spanish — Southern Enchantment"},
            {"id":"it",    "name":"Italian — Ancient Spell Tongue"},
            {"id":"pt",    "name":"Portuguese — Sea Witch Voice"},
            {"id":"ru",    "name":"Russian — Slavic Dark Arts"},
            {"id":"ja",    "name":"Japanese — Eastern Magic"},
            {"id":"zh-CN", "name":"Chinese — Dragon Emperor"},
            {"id":"hi",    "name":"Hindi — Ancient Sanskrit Tongue"},
            {"id":"ar",    "name":"Arabic — Desert Sorcerer"},
        ]
    elif TTS_ENGINE == "pyttsx3":
        try:
            import pyttsx3
            e = pyttsx3.init()
            pv = e.getProperty("voices")
            voices = [{"id": v.id, "name": v.name} for v in pv]
            e.stop()
        except Exception:
            voices = [{"id":"default","name":"Default System Voice"}]
    elif TTS_ENGINE == "espeak":
        try:
            r = subprocess.run(["espeak","--voices"], capture_output=True, text=True, timeout=5)
            voices = []
            for line in r.stdout.strip().split("\n")[1:30]:
                p = line.split()
                if len(p) >= 2: voices.append({"id": p[1], "name": p[3] if len(p)>3 else p[1]})
        except Exception:
            voices = [{"id":"en","name":"English"}]
    else:
        voices = [{"id":"none","name":"No TTS engine — install gTTS or pyttsx3"}]

    return ok({"voices": voices, "count": len(voices), "engine": TTS_ENGINE})


# ══════════════════════════════════════════════════════════════
# ROUTE: Save Scroll  (POST /api/spell/save)
# ══════════════════════════════════════════════════════════════
@app.route("/api/spell/save", methods=["POST"])
def save_scroll():
    """
    JSON body: { title, content, type, tags[] }
    """
    b = request.get_json(silent=True) or {}
    content = b.get("content","").strip()
    title   = b.get("title","Untitled Scroll").strip()
    stype   = b.get("type","custom")
    tags    = b.get("tags",[])

    if not content:
        return err("Cannot seal an empty scroll")

    sid  = uuid.uuid4().hex[:12]
    now  = datetime.utcnow().isoformat() + "Z"
    data = {
        "id": sid, "title": title, "content": content,
        "type": stype, "tags": tags,
        "word_count": len(content.split()), "char_count": len(content),
        "created_at": now, "updated_at": now,
    }
    (SCROLLS_DIR / f"{sid}.json").write_text(json.dumps(data, indent=2, ensure_ascii=False))
    log.info(f"Scroll saved: {sid} — {title!r}")
    return ok(data, f"Scroll '{title}' sealed in the Hogwarts archives", 201)


# ══════════════════════════════════════════════════════════════
# ROUTE: List Scrolls  (GET /api/spell/scrolls)
# ══════════════════════════════════════════════════════════════
@app.route("/api/spell/scrolls")
def list_scrolls():
    """
    Query params: type, tag, q (search), limit
    """
    ftype = request.args.get("type")
    ftag  = request.args.get("tag")
    q     = request.args.get("q","").lower()
    limit = min(int(request.args.get("limit",100)), 500)

    out = []
    for f in sorted(SCROLLS_DIR.glob("*.json"),
                    key=lambda x: x.stat().st_mtime, reverse=True):
        try:
            d = json.loads(f.read_text())
            if ftype and d.get("type") != ftype: continue
            if ftag  and ftag not in d.get("tags",[]): continue
            if q and q not in d.get("title","").lower() \
                 and q not in d.get("content","").lower(): continue
            out.append({
                "id":         d["id"],
                "title":      d["title"],
                "type":       d.get("type","custom"),
                "tags":       d.get("tags",[]),
                "word_count": d.get("word_count",0),
                "char_count": d.get("char_count",0),
                "preview":    d["content"][:140] + ("…" if len(d["content"])>140 else ""),
                "created_at": d["created_at"],
                "updated_at": d.get("updated_at"),
            })
            if len(out) >= limit: break
        except Exception: continue

    return ok({"scrolls": out, "total": len(out)})


# ══════════════════════════════════════════════════════════════
# ROUTE: Get / Update / Delete Scroll
# ══════════════════════════════════════════════════════════════
@app.route("/api/spell/scroll/<sid>", methods=["GET","PUT","DELETE"])
def scroll_crud(sid):
    path = SCROLLS_DIR / f"{sid}.json"
    if not path.exists():
        return err(f"Scroll '{sid}' not found in archives", 404)

    if request.method == "GET":
        return ok(json.loads(path.read_text()), "Scroll retrieved")

    if request.method == "DELETE":
        path.unlink()
        log.info(f"Scroll deleted: {sid}")
        return ok({"deleted_id": sid}, "Scroll vanished — Evanesco!")

    # PUT — update
    b = request.get_json(silent=True) or {}
    d = json.loads(path.read_text())
    for field in ("title","content","tags","type"):
        if field in b: d[field] = b[field]
    if "content" in b:
        d["word_count"] = len(b["content"].split())
        d["char_count"] = len(b["content"])
    d["updated_at"] = datetime.utcnow().isoformat() + "Z"
    path.write_text(json.dumps(d, indent=2, ensure_ascii=False))
    return ok(d, "Scroll updated")


# ══════════════════════════════════════════════════════════════
# ROUTE: Hogwarts Latin Translator  (POST /api/spell/translate)
# ══════════════════════════════════════════════════════════════
@app.route("/api/spell/translate", methods=["POST"])
def translate():
    b    = request.get_json(silent=True) or {}
    text = b.get("text","").strip()
    if not text: return err("Blank scroll — nothing to translate")

    DICT = {
        "hello":"salutatio","goodbye":"vale","please":"quaeso","thank":"gratias",
        "yes":"ita","no":"non","i":"ego","you":"tu","we":"nos","they":"illi",
        "help":"auxilium","magic":"magia","spell":"incantamentum","wand":"virga",
        "wizard":"magus","witch":"maga","school":"schola","teacher":"magister",
        "student":"discipulus","fire":"ignis","water":"aqua","earth":"terra",
        "air":"aer","light":"lux","dark":"tenebrae","power":"potestas",
        "friend":"amicus","enemy":"hostis","love":"amor","book":"liber",
        "knowledge":"scientia","truth":"veritas","secret":"arcanum",
        "forbidden":"vetitum","ancient":"antiquus","strong":"fortis",
        "wise":"sapiens","brave":"audax","fly":"volare","run":"currere",
        "see":"videre","hear":"audire","speak":"loqui","write":"scribere",
        "read":"legere","open":"aperi","close":"claude","stop":"desiste",
        "come":"veni","go":"abi","find":"invenire","hide":"celare",
        "destroy":"destruere","protect":"protege","create":"creare",
        "time":"tempus","mind":"mens","soul":"anima","heart":"cor",
        "door":"porta","window":"fenestra","sky":"caelum","moon":"luna",
        "sun":"sol","star":"stella","death":"mors","life":"vita",
    }
    SFXS = [
        ("tion","tio"),("ing","o"),("ment","mentum"),("ness","itas"),
        ("ful","osus"),("less","sine"),("able","abilis"),("ed","atus"),("er","or"),
    ]

    words = text.split()
    result = []
    for w in words:
        clean = w.lower().strip(".,!?;:'\"")
        punc  = w[len(clean):]
        up    = w[0].isupper()
        tr    = DICT.get(clean, None)
        if tr is None:
            tr = clean
            for suf, rep in SFXS:
                if tr.endswith(suf):
                    tr = tr[:-len(suf)] + rep; break
            if len(tr)>3 and not tr.endswith(("us","um","is","o","a","e")):
                tr += "us" if tr[-1] in "bcdfghjklmnpqrstvwxyz" else "m"
        result.append((tr.capitalize() if up else tr) + punc)

    translated = " ".join(result)

    # Spell name
    fw   = words[0].lower().strip(".,!?") if words else "magnus"
    root = DICT.get(fw, fw[:5] + "io")
    spell_name = root.upper() + "!"

    tl = text.lower()
    if any(w in tl for w in ["brave","courage","lion","bold","fight","gryff"]):
        house = "Gryffindor"
    elif any(w in tl for w in ["wise","learn","knowledge","clever","eagle","raven"]):
        house = "Ravenclaw"
    elif any(w in tl for w in ["loyal","kind","patient","badger","hard","huff"]):
        house = "Hufflepuff"
    elif any(w in tl for w in ["ambition","power","cunning","snake","pure","slyth"]):
        house = "Slytherin"
    else:
        house = ["Gryffindor","Ravenclaw","Hufflepuff","Slytherin"][len(text) % 4]

    return ok({
        "original":   text,
        "translated": translated,
        "spell_name": spell_name,
        "house":      house,
        "word_count": len(words),
    }, "Text transmuted into ancient magical tongue")


# ══════════════════════════════════════════════════════════════
# ROUTE: Admin
# ══════════════════════════════════════════════════════════════
@app.route("/api/admin/stats")
def stats():
    scrolls = list(SCROLLS_DIR.glob("*.json"))
    caches  = list(CACHE_DIR.glob("*.mp3"))
    csz     = sum(f.stat().st_size for f in caches)
    types   = {}
    words   = 0
    for f in scrolls:
        try:
            d = json.loads(f.read_text())
            t = d.get("type","custom")
            types[t] = types.get(t,0) + 1
            words += d.get("word_count",0)
        except Exception: pass
    return ok({
        "scrolls":     {"total": len(scrolls), "by_type": types, "total_words": words},
        "audio_cache": {"files": len(caches), "size_mb": round(csz/1_000_000, 2)},
        "engines":     {"stt": STT_ENGINE, "tts": TTS_ENGINE},
    })

@app.route("/api/admin/clear-cache", methods=["DELETE"])
def clear_cache():
    n = 0
    for f in CACHE_DIR.glob("*.mp3"):
        f.unlink(); n += 1
    return ok({"cleared": n}, f"Cleared {n} audio enchantments")


# ══════════════════════════════════════════════════════════════
# Error Handlers
# ══════════════════════════════════════════════════════════════
@app.errorhandler(404)
def e404(e): return err("Route not found in the Spell Book", 404)
@app.errorhandler(405)
def e405(e): return err("Wrong HTTP method — check your incantation", 405)
@app.errorhandler(500)
def e500(e): return err("Something dark stirs in the Department of Mysteries", 500)


# ══════════════════════════════════════════════════════════════
# Entry Point
# ══════════════════════════════════════════════════════════════
if __name__ == "__main__":
    print(r"""
 ╔════════════════════════════════════════════════════════════╗
 ║    🏰  HOGWARTS VOICE SPELLBOOK  v2.0  🏰                 ║
 ╠════════════════════════════════════════════════════════════╣
 ║  Open your browser at:  http://localhost:5000              ║
 ╠════════════════════════════════════════════════════════════╣
 ║  API Enchantments:                                         ║
 ║  GET  /api/health              Health + engine info        ║
 ║  POST /api/sonorus/transcribe  Audio → Text (STT)          ║
 ║  POST /api/vox-animus/speak    Text  → Audio (TTS)         ║
 ║  GET  /api/vox-animus/voices   Available TTS voices        ║
 ║  POST /api/spell/save          Save transcript scroll      ║
 ║  GET  /api/spell/scrolls       List saved scrolls          ║
 ║  GET  /api/spell/scroll/<id>   Fetch one scroll            ║
 ║  PUT  /api/spell/scroll/<id>   Update scroll               ║
 ║  DEL  /api/spell/scroll/<id>   Delete scroll               ║
 ║  POST /api/spell/translate     Hogwarts Latin translator   ║
 ║  GET  /api/admin/stats         Usage statistics            ║
 ║  DEL  /api/admin/clear-cache   Clear audio cache           ║
 ╚════════════════════════════════════════════════════════════╝
""")
    app.run(host="0.0.0.0", port=5000, debug=False)
