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
BASE = os.environ.get("RELAY_BASE_URL", "https://<your-relay-domain>")
HERE = os.path.dirname(os.path.abspath(__file__))
TOKEN = open(os.path.join(HERE, ".relay-token")).read().strip()
LOG = os.path.join(HERE, "context-log.jsonl")
LOG_MAX = int(os.environ.get("CONTEXT_LOG_MAX", "200"))      # entries on disk
CONTEXT_SHOW = int(os.environ.get("CONTEXT_SHOW", "30"))     # entries in `list`
TEXT_CAP = int(os.environ.get("CONTEXT_TEXT_CAP", "2000"))   # chars/entry shown

def call(method, path, body=None, raw=None, headers=None):
    h = {"Authorization": f"Bearer {TOKEN}"}
    if headers: h.update(headers)
    data = raw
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
    batches = sorted(data.get("batches", []), key=lambda x: x.get("received_at", 0))
    data["batches"] = batches
    new = [{"role": "user", "batch_id": x.get("batch_id"),
            "ts": x.get("received_at"), "text": x.get("text", ""),
            "media_ids": x.get("media_ids", [])} for x in batches]
    entries = log_entries(new)
    data["context_recent"] = recent(entries, {x.get("batch_id") for x in batches})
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
    s, b = call("POST", "/queue/ack", {"batch_id": sys.argv[2]}); print(s, b.decode())
elif cmd == "reply":
    s, b = call("POST", "/reply", {"text": sys.argv[2]})
    print(s, b.decode())
    if s == 200:
        log_entries([{"role": "assistant", "ts": time.time(), "text": sys.argv[2]}])
elif cmd == "media":  # media <media_id> <outfile>
    s, b = call("GET", f"/media/{sys.argv[2]}")
    open(sys.argv[3], "wb").write(b); print(s, len(b), sys.argv[3])
elif cmd == "send-media":  # send-media <kind> <file> [caption] [playtime_ms for voice]
    kind, path = sys.argv[2], sys.argv[3]
    caption = sys.argv[4] if len(sys.argv) > 4 else ""
    if caption:
        print(call("POST", "/reply", {"text": caption})[0])
    data = open(path, "rb").read()
    fn = os.path.basename(path)
    if kind == "image" and len(data) > 220 * 1024:
        import subprocess, tempfile
        with tempfile.NamedTemporaryFile(suffix=".jpg", delete=False) as tf: out = tf.name
        subprocess.run(["ffmpeg", "-y", "-v", "error", "-i", path, "-vf",
                        "scale='min(1080,iw)':-2", "-q:v", "6", out], check=True)
        data = open(out, "rb").read(); fn = os.path.splitext(fn)[0] + ".jpg"; os.unlink(out)
    extra = f"&playtime_ms={sys.argv[5]}" if kind == "voice" and len(sys.argv) > 5 else ""
    s, b = call("POST", f"/reply-media?kind={kind}&filename={urllib.request.quote(fn)}{extra}",
                raw=data, headers={"Idempotency-Key": uuid.uuid4().hex,
                                   "Content-Type": "application/octet-stream"})
    print(s, b.decode())
    if s == 200:
        log_entries([{"role": "assistant", "ts": time.time(),
                      "text": (caption + f" [发送{kind}文件 {fn}]").strip()}])
elif cmd == "typing":  # typing [start|stop]
    st = 2 if len(sys.argv) > 2 and sys.argv[2] == "stop" else 1
    s, b = call("POST", "/typing", {"status": st}); print(s, b.decode())
elif cmd == "health":
    print(urllib.request.urlopen(BASE + "/health", timeout=15).read().decode())
else:
    print("usage: list|context|ack <id>|reply <text>|typing [start|stop]|media <id> <out>|send-media <kind> <file> [caption]|health")
