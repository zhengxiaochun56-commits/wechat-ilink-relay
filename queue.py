#!/usr/bin/env python3
"""WeChat relay helper. Token from .relay-token next to this file, never printed.

Context fix (2026-12-23): every wake (hook or wake-mail) starts a fresh
worker with no memory of earlier WeChat turns, and acked batches vanish
from the queue -- so replies drifted off-topic. This helper now keeps a
WeChat-only conversation log (context-log.jsonl, 0600, last 200 entries):
`list` records each new user batch (deduped by batch_id) and returns the
recent log as `context_recent`; `reply` / `send-media` record the
assistant side after a successful send. Read context_recent before
replying and answer only the newest batch(es), in that context.
"""
import fcntl, json, os, sys, time, urllib.request, urllib.error, uuid
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from context_policy import mark_important, plan_context, recent_rounds
BASE = os.environ.get("RELAY_BASE_URL", "https://<your-relay-domain>")
HERE = os.path.dirname(os.path.abspath(__file__))
try:
    TOKEN = open(os.path.join(HERE, ".relay-token")).read().strip()
except OSError:
    TOKEN = os.environ.get("RELAY_TOKEN", "").strip()
if not TOKEN:
    print("missing relay token: put it in .relay-token (chmod 600) "
          "or set RELAY_TOKEN", file=sys.stderr)
    sys.exit(2)
if "<your-relay-domain>" in BASE:
    print("RELAY_BASE_URL not set (still placeholder)", file=sys.stderr)
    sys.exit(2)
LOG = os.path.join(HERE, "context-log.jsonl")
LOG_MAX = int(os.environ.get("CONTEXT_LOG_MAX", "200"))      # entries on disk
CONTEXT_SHOW = int(os.environ.get("CONTEXT_SHOW", "10"))     # entries in `list`
TEXT_CAP = int(os.environ.get("CONTEXT_TEXT_CAP", "500"))   # chars/entry shown

def call(method, path, body=None, raw=None, headers=None, raw_file=None):
    h = {"Authorization": f"Bearer {TOKEN}"}
    if headers: h.update(headers)
    data = raw_file if raw_file is not None else raw
    if body is not None:
        data = json.dumps(body).encode(); h["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, method=method, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()

def _read_log(f):
    f.seek(0)
    out = []
    for line in f:
        line = line.strip()
        if line:
            try: out.append(json.loads(line))
            except ValueError: pass
    return out

def log_entries(new_entries):
    """Append entries (dedup user batches by batch_id), trim, return full log."""
    fd = os.open(LOG, os.O_CREAT | os.O_RDWR, 0o600)
    with os.fdopen(fd, "r+", encoding="utf-8") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        entries = _read_log(f)
        seen = {e.get("batch_id") for e in entries if e.get("role") == "user"}
        for e in new_entries:
            if e.get("role") == "user" and e.get("batch_id") in seen:
                continue
            if len(e.get("text") or "") > TEXT_CAP:
                e = {**e, "text": e["text"][:TEXT_CAP]}
            e = {**e, "important": mark_important(e.get("text") or "")}
            entries.append(e)
            if e.get("role") == "user":
                seen.add(e.get("batch_id"))
        entries = entries[-LOG_MAX:]
        f.seek(0); f.truncate()
        for e in entries:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
        f.flush()
        return entries

def recent(entries, exclude_batch_ids=()):
    show = [e for e in entries if e.get("batch_id") not in exclude_batch_ids]
    out = []
    for e in show[-CONTEXT_SHOW:]:
        full = e.get("text") or ""
        shown = full[:TEXT_CAP]
        if len(full) > TEXT_CAP:
            shown += f"\n[已截断：原文 {len(full)} 字，仅保留前 {TEXT_CAP} 字]"
        item = {"role": e.get("role"), "ts": e.get("ts"), "text": shown}
        if e.get("media_ids"): item["media_ids"] = e["media_ids"]
        out.append(item)
    return out

cmd = sys.argv[1] if len(sys.argv) > 1 else "list"
if cmd == "list":
    _q = "/queue?slim=1"
    if len(sys.argv) > 2:
        _q += "&since=" + urllib.request.quote(sys.argv[2])
    s, b = call("GET", _q)
    try:
        data = json.loads(b.decode())
    except ValueError:
        print(b.decode()); sys.exit(0)
    batches = sorted(data.get("batches", []), key=lambda x: x.get("received_at") or x.get("created_at") or 0)
    data["batches"] = batches
    new = [{"role": "user", "batch_id": x.get("batch_id"),
            "ts": x.get("received_at") or x.get("created_at"), "text": x.get("text", ""),
            "media_ids": x.get("media_ids", [])} for x in batches]
    entries = log_entries(new)
    latest_text = batches[-1].get("text", "") if batches else ""
    plan = plan_context(latest_text)
    data["plan_context"] = plan
    if plan["clear_context"] or plan["read_rounds"] == 0:
        data["context_recent"] = []
    else:
        shown = recent(entries, {x.get("batch_id") for x in batches})
        data["context_recent"] = recent_rounds(shown, plan["read_rounds"])
    data["context_note"] = (
        "context_recent 是微信渠道最近的对话记录（旧→新），不含当前 batches。"
        "回复前先读它接上文：只回答 batches 里的最新消息，指代不清先结合上文推断，"
        "仍不清就问一句，不要猜新话题、不要把主聊天/记忆里的其他话题带进来跑题。"
        "用 reply/send-media 回复会自动记入上下文日志；回复成功后再 ack。")
    print(json.dumps(data, ensure_ascii=False))
elif cmd == "context":
    entries = log_entries([])
    print(json.dumps(recent(entries), ensure_ascii=False))
elif cmd == "ack":
    s, b = call("POST", "/queue/ack",
                {"batch_id": sys.argv[2], "replied": True})
    print(s, b.decode())
elif cmd == "reply":
    s, b = call("POST", "/reply", {"text": sys.argv[2]})
    print(s, b.decode())
    if s == 200:
        log_entries([{"role": "assistant", "ts": time.time(), "text": sys.argv[2]}])
elif cmd == "media":  # media <media_id> <outfile>
    s, b = call("GET", f"/media/{sys.argv[2]}")
    if s != 200:
        print(s, b.decode(errors="replace")); sys.exit(1)
    open(sys.argv[3], "wb").write(b); print(s, len(b), sys.argv[3])
elif cmd == "send-media":  # send-media <kind> <file> [caption] [playtime_ms]
    import hashlib
    kind, path = sys.argv[2], sys.argv[3]
    caption = sys.argv[4] if len(sys.argv) > 4 else ""
    fn = os.path.basename(path)
    send_path = path
    tmp_out = None
    if kind == "image" and os.path.getsize(path) > 220 * 1024:
        import subprocess, tempfile
        with tempfile.NamedTemporaryFile(suffix=".jpg", delete=False) as tf:
            tmp_out = tf.name
        try:
            subprocess.run(["ffmpeg", "-y", "-v", "error", "-i", path, "-vf",
                            "scale='min(1080,iw)':-2", "-q:v", "6", tmp_out],
                           check=True)
            send_path = tmp_out
            fn = os.path.splitext(fn)[0] + ".jpg"
        except Exception:
            print("ffmpeg unavailable/failed; sending original image",
                  file=sys.stderr)
    # Deterministic idempotency key from streamed file hash (retry-safe,
    # never loads the whole file into memory).
    digest = hashlib.md5(kind.encode())
    with open(send_path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    extra = f"&playtime_ms={sys.argv[5]}" if kind == "voice" and len(sys.argv) > 5 else ""
    try:
        with open(send_path, "rb") as fh:
            s, b = call(
                "POST",
                f"/reply-media?kind={kind}&filename={urllib.request.quote(fn)}{extra}",
                raw_file=fh,
                headers={"Idempotency-Key": "media-" + digest.hexdigest(),
                         "Content-Type": "application/octet-stream",
                         "Content-Length": str(os.path.getsize(send_path))})
    finally:
        if tmp_out and os.path.exists(tmp_out):
            os.unlink(tmp_out)
    print(s, b.decode())
    if s == 200:
        # Caption only after media success: no orphan caption on failure.
        if caption:
            print(call("POST", "/reply", {"text": caption})[0])
        log_entries([{"role": "assistant", "ts": time.time(),
                      "text": (caption + f" [发送{kind}文件 {fn}]").strip()}])
elif cmd == "typing":  # typing [start|stop]
    st = 2 if len(sys.argv) > 2 and sys.argv[2] == "stop" else 1
    s, b = call("POST", "/typing", {"status": st}); print(s, b.decode())
elif cmd == "health":
    try:
        print(urllib.request.urlopen(BASE + "/health", timeout=15)
              .read().decode())
    except Exception as exc:
        print(f"health check failed: {type(exc).__name__}: {exc}",
              file=sys.stderr)
        sys.exit(1)
else:
    print("usage: list|context|ack <id>|reply <text>|typing [start|stop]|media <id> <out>|send-media <kind> <file> [caption]|health")
