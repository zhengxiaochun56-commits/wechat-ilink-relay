"""SQLite storage: queue batches, media metadata, outbound state.

aes_key / encrypt_query_param live only in media_secrets (relay-side),
never in queue payloads or API responses.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS batches(
  batch_id TEXT PRIMARY KEY,
  created_at REAL NOT NULL,
  acked_at REAL,
  payload_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS media(
  media_id TEXT PRIMARY KEY,
  batch_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  filename TEXT NOT NULL,
  size INTEGER NOT NULL DEFAULT 0,
  md5 TEXT NOT NULL DEFAULT '',
  mime TEXT NOT NULL DEFAULT 'application/octet-stream',
  path TEXT NOT NULL DEFAULT '',
  status TEXT NOT NULL DEFAULT 'stored',
  note TEXT NOT NULL DEFAULT '',
  created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS media_secrets(
  media_id TEXT PRIMARY KEY,
  aes_key TEXT NOT NULL DEFAULT '',
  encrypt_query_param TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS pending_senders(
  sender_id TEXT PRIMARY KEY,
  first_seen REAL NOT NULL,
  msg_count INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS context_tokens(
  sender_id TEXT PRIMARY KEY,
  token TEXT NOT NULL,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS outbound(
  idempotency_key TEXT PRIMARY KEY,
  kind TEXT NOT NULL,
  filename TEXT NOT NULL,
  status TEXT NOT NULL,
  error TEXT NOT NULL DEFAULT '',
  size INTEGER NOT NULL DEFAULT 0,
  md5 TEXT NOT NULL DEFAULT '',
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS seen_messages(
  msg_key TEXT PRIMARY KEY,
  seen_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS wake_outbox(
  batch_id TEXT PRIMARY KEY,
  status TEXT NOT NULL DEFAULT 'pending',
  attempts INTEGER NOT NULL DEFAULT 0,
  next_retry_at REAL NOT NULL DEFAULT 0,
  last_error TEXT NOT NULL DEFAULT '',
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""


class Db:
    def __init__(self, path: str):
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.executescript(SCHEMA)
            # Migrate pre-existing outbound tables (size/md5 added in deep-fix).
            cols = {r[1] for r in self._conn.execute("PRAGMA table_info(outbound)")}
            if "size" not in cols:
                self._conn.execute(
                    "ALTER TABLE outbound ADD COLUMN size INTEGER NOT NULL DEFAULT 0")
            if "md5" not in cols:
                self._conn.execute(
                    "ALTER TABLE outbound ADD COLUMN md5 TEXT NOT NULL DEFAULT ''")
            self._conn.commit()

    def close(self):
        with self._lock:
            self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            self._conn.close()

    # -- meta -------------------------------------------------------------
    def get_meta(self, key: str, default: str = "") -> str:
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM meta WHERE key=?", (key,)
            ).fetchone()
        return row["value"] if row else default

    def set_meta(self, key: str, value: str):
        with self._lock:
            self._conn.execute(
                "INSERT INTO meta(key,value) VALUES(?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, value),
            )
            self._conn.commit()

    # -- owner / whitelist -------------------------------------------------
    def owner_id(self) -> str:
        return self.get_meta("owner_id", "")

    def bind_owner(self, sender_id: str):
        self.set_meta("owner_id", sender_id)

    def is_pending(self, sender_id: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM pending_senders WHERE sender_id=?", (sender_id,)
            ).fetchone()
        return row is not None

    def list_pending(self) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT sender_id,first_seen,msg_count FROM pending_senders "
                "ORDER BY first_seen"
            ).fetchall()
        return [dict(r) for r in rows]

    def note_pending(self, sender_id: str):
        with self._lock:
            self._conn.execute(
                "INSERT INTO pending_senders(sender_id,first_seen,msg_count) "
                "VALUES(?,?,1) ON CONFLICT(sender_id) DO UPDATE SET "
                "msg_count=msg_count+1",
                (sender_id, time.time()),
            )
            self._conn.commit()

    # -- context tokens (relay-side only) ----------------------------------
    def set_context_token(self, sender_id: str, token: str):
        if not token:
            return
        with self._lock:
            self._conn.execute(
                "INSERT INTO context_tokens(sender_id,token,updated_at) "
                "VALUES(?,?,?) ON CONFLICT(sender_id) DO UPDATE SET "
                "token=excluded.token, updated_at=excluded.updated_at",
                (sender_id, token, time.time()),
            )
            self._conn.commit()

    def context_token(self, sender_id: str) -> str:
        with self._lock:
            row = self._conn.execute(
                "SELECT token FROM context_tokens WHERE sender_id=?", (sender_id,)
            ).fetchone()
        return row["token"] if row else ""

    # -- batches / queue ----------------------------------------------------
    def add_batch(self, batch_id: str, payload: dict,
                  enqueue_wake: bool = False):
        """Insert batch; with enqueue_wake, the wake_outbox row is written
        in the same transaction, so a crash right after add_batch can
        never lose the wake (no async-spawn window)."""
        now = time.time()
        with self._lock:
            self._conn.execute(
                "INSERT INTO batches(batch_id,created_at,payload_json) VALUES(?,?,?)",
                (batch_id, now, json.dumps(payload, ensure_ascii=False)),
            )
            if enqueue_wake:
                self._conn.execute(
                    "INSERT OR IGNORE INTO wake_outbox"
                    "(batch_id,status,attempts,next_retry_at,created_at,updated_at) "
                    "VALUES(?,'pending',0,0,?,?)",
                    (batch_id, now, now),
                )
            self._conn.commit()

    def unacked_batches(self, since: float = 0.0,
                        limit: int = 0) -> list[dict]:
        sql = ("SELECT * FROM batches WHERE acked_at IS NULL "
               "AND created_at>? ORDER BY created_at")
        params: list = [since]
        if limit > 0:
            sql += " LIMIT ?"
            params.append(limit)
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        out = []
        for row in rows:
            payload = json.loads(row["payload_json"])
            payload["batch_id"] = row["batch_id"]
            payload["created_at"] = row["created_at"]
            payload["media"] = self.media_for_batch(row["batch_id"])
            out.append(payload)
        return out

    def oldest_unacked(self) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT batch_id,created_at FROM batches "
                "WHERE acked_at IS NULL ORDER BY created_at LIMIT 1"
            ).fetchone()
        return dict(row) if row else None

    def recent_open_batch(self, sender_id: str, since: float) -> dict | None:
        """Latest unacked batch from sender created at/after `since`."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT batch_id,created_at,payload_json FROM batches "
                "WHERE acked_at IS NULL AND created_at>=? "
                "ORDER BY created_at DESC", (since,)
            ).fetchall()
        for row in rows:
            payload = json.loads(row["payload_json"])
            if payload.get("sender_id") == sender_id:
                payload["batch_id"] = row["batch_id"]
                payload["created_at"] = row["created_at"]
                return payload
        return None

    def append_to_batch(self, batch_id: str, text: str,
                        media_ids: list, received_at: float,
                        text_max_chars: int = 0) -> bool:
        """Merge one inbound message into an open (unacked) batch.
        Returns False if batch missing/already acked (caller makes new)."""
        with self._lock:
            row = self._conn.execute(
                "SELECT acked_at,payload_json FROM batches WHERE batch_id=?",
                (batch_id,)).fetchone()
            if row is None or row["acked_at"] is not None:
                return False
            payload = json.loads(row["payload_json"])
            messages = payload.get("messages")
            if not isinstance(messages, list):
                messages = [{
                    "text": payload.get("text", ""),
                    "media_ids": payload.get("media_ids", []),
                    "received_at": payload.get("received_at", received_at),
                }]
            messages.append({"text": text, "media_ids": list(media_ids),
                             "received_at": received_at})
            payload["messages"] = messages
            payload["message_count"] = len(messages)
            merged = "\n".join(
                m["text"] for m in messages if m.get("text"))
            payload["text_original_chars"] = len(merged)
            if text_max_chars > 0 and len(merged) > text_max_chars:
                payload["text"] = merged[:text_max_chars] + (
                    f"\n[已截断：原文 {len(merged)} 字，"
                    f"仅保留前 {text_max_chars} 字]")
                payload["text_truncated"] = True
            else:
                payload["text"] = merged
                payload["text_truncated"] = False
            merged_media = list(payload.get("media_ids", []))
            for mid in media_ids:
                if mid not in merged_media:
                    merged_media.append(mid)
            payload["media_ids"] = merged_media
            payload["last_received_at"] = received_at
            self._conn.execute(
                "UPDATE batches SET payload_json=? WHERE batch_id=?",
                (json.dumps(payload, ensure_ascii=False), batch_id))
            self._conn.commit()
            return True

    def queue_depth(self) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM batches WHERE acked_at IS NULL"
            ).fetchone()
        return int(row["n"])

    def ack(self, batch_id: str) -> tuple[bool, bool]:
        """Returns (exists, already_acked). Idempotent."""
        with self._lock:
            row = self._conn.execute(
                "SELECT acked_at FROM batches WHERE batch_id=?", (batch_id,)
            ).fetchone()
            if row is None:
                return (False, False)
            if row["acked_at"] is not None:
                return (True, True)
            self._conn.execute(
                "UPDATE batches SET acked_at=? WHERE batch_id=?",
                (time.time(), batch_id),
            )
            self._conn.commit()
            return (True, False)

    # -- media ---------------------------------------------------------------
    def add_media(self, media: dict, aes_key: str = "", encrypt_query_param: str = ""):
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO media(media_id,batch_id,kind,filename,"
                "size,md5,mime,path,status,note,created_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (
                    media["media_id"], media["batch_id"], media["kind"],
                    media["filename"], media.get("size", 0), media.get("md5", ""),
                    media.get("mime", "application/octet-stream"),
                    media.get("path", ""), media.get("status", "stored"),
                    media.get("note", ""), time.time(),
                ),
            )
            if aes_key or encrypt_query_param:
                self._conn.execute(
                    "INSERT OR REPLACE INTO media_secrets"
                    "(media_id,aes_key,encrypt_query_param) VALUES(?,?,?)",
                    (media["media_id"], aes_key, encrypt_query_param),
                )
            self._conn.commit()

    def media_for_batch(self, batch_id: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT media_id,kind,filename,size,md5,mime,status,note "
                "FROM media WHERE batch_id=? ORDER BY created_at",
                (batch_id,),
            ).fetchall()
        return [dict(r) for r in rows]

    def get_media(self, media_id: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM media WHERE media_id=?", (media_id,)
            ).fetchone()
        return dict(row) if row else None

    def find_stored_media_by_encrypt_param(self, param: str) -> dict | None:
        """Dedup: same CDN encrypt_query_param already stored -> reuse."""
        if not param:
            return None
        with self._lock:
            row = self._conn.execute(
                "SELECT m.* FROM media m JOIN media_secrets s "
                "ON s.media_id=m.media_id "
                "WHERE s.encrypt_query_param=? AND m.status='stored' "
                "AND m.path<>'' ORDER BY m.created_at LIMIT 1",
                (param,)).fetchone()
        return dict(row) if row else None

    def media_path_refcount(self, path: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM media WHERE path=?",
                (path,)).fetchone()
        return int(row["n"]) if row else 0

    def wake_counts(self) -> dict:
        with self._lock:
            rows = self._conn.execute(
                "SELECT status, COUNT(*) AS n FROM wake_outbox "
                "GROUP BY status").fetchall()
        counts = {r["status"]: int(r["n"]) for r in rows}
        return {"pending": counts.get("pending", 0),
                "dead_letter": counts.get("dead_letter", 0),
                "sent": counts.get("sent", 0)}

    def retention_cleanup(self, now: float, seen_days: float,
                          acked_days: float,
                          outbound_days: float) -> dict:
        """Delete expired seen/acked/outbound rows. 0 days = keep forever.
        media_secrets rows go with their media (handled in app cleanup);
        here orphan secrets (media already gone) are swept too."""
        removed = {}
        with self._lock:
            if seen_days > 0:
                cur = self._conn.execute(
                    "DELETE FROM seen_messages WHERE seen_at<?",
                    (now - seen_days * 86400,))
                removed["seen"] = cur.rowcount
            if acked_days > 0:
                cur = self._conn.execute(
                    "DELETE FROM batches WHERE acked_at IS NOT NULL "
                    "AND acked_at<?", (now - acked_days * 86400,))
                removed["acked_batches"] = cur.rowcount
                cur = self._conn.execute(
                    "DELETE FROM wake_outbox WHERE status='sent' "
                    "AND updated_at<?", (now - acked_days * 86400,))
                removed["wake_sent"] = cur.rowcount
            if outbound_days > 0:
                cur = self._conn.execute(
                    "DELETE FROM outbound WHERE updated_at<?",
                    (now - outbound_days * 86400,))
                removed["outbound"] = cur.rowcount
            cur = self._conn.execute(
                "DELETE FROM media_secrets WHERE media_id NOT IN "
                "(SELECT media_id FROM media)")
            removed["orphan_media_secrets"] = cur.rowcount
            self._conn.commit()
        return removed

    def delete_media_secret(self, media_id: str):
        with self._lock:
            self._conn.execute(
                "DELETE FROM media_secrets WHERE media_id=?", (media_id,))
            self._conn.commit()

    def media_total_bytes(self) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(SUM(size),0) AS n FROM media WHERE status='stored'"
            ).fetchone()
        return int(row["n"])

    def expired_acked_media(self, retain_s: float, now: float) -> list[dict]:
        """Media whose batch was acked more than retain_s ago. Unacked never."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT m.* FROM media m JOIN batches b ON b.batch_id=m.batch_id "
                "WHERE b.acked_at IS NOT NULL AND b.acked_at < ?",
                (now - retain_s,),
            ).fetchall()
        return [dict(r) for r in rows]

    def delete_media(self, media_id: str):
        with self._lock:
            self._conn.execute("DELETE FROM media WHERE media_id=?", (media_id,))
            self._conn.execute(
                "DELETE FROM media_secrets WHERE media_id=?", (media_id,)
            )
            self._conn.commit()

    # -- outbound -------------------------------------------------------------
    def outbound_get(self, key: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM outbound WHERE idempotency_key=?", (key,)
            ).fetchone()
        return dict(row) if row else None

    def outbound_put(self, key: str, kind: str, filename: str, status: str,
                     error: str = "", size: int | None = None,
                     md5: str | None = None):
        now = time.time()
        with self._lock:
            self._conn.execute(
                "INSERT INTO outbound(idempotency_key,kind,filename,status,error,"
                "size,md5,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(idempotency_key) DO UPDATE SET status=excluded.status,"
                " error=excluded.error, updated_at=excluded.updated_at,"
                " size=CASE WHEN excluded.size>0 THEN excluded.size ELSE outbound.size END,"
                " md5=CASE WHEN excluded.md5<>'' THEN excluded.md5 ELSE outbound.md5 END",
                (key, kind, filename, status, error, size or 0, md5 or "", now, now),
            )
            self._conn.commit()

    # -- inbound dedupe -----------------------------------------------------
    def is_seen(self, msg_key: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM seen_messages WHERE msg_key=?", (msg_key,)
            ).fetchone()
        return row is not None

    def mark_seen(self, msg_key: str):
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO seen_messages(msg_key,seen_at) VALUES(?,?)",
                (msg_key, time.time()),
            )
            self._conn.commit()

    # -- wake outbox (persist + retry, never lose a wake) -------------------
    def wake_enqueue(self, batch_id: str) -> str:
        """Insert pending wake if absent. Returns current status."""
        now = time.time()
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO wake_outbox"
                "(batch_id,status,attempts,next_retry_at,created_at,updated_at) "
                "VALUES(?,'pending',0,0,?,?)",
                (batch_id, now, now),
            )
            self._conn.commit()
            row = self._conn.execute(
                "SELECT status FROM wake_outbox WHERE batch_id=?", (batch_id,)
            ).fetchone()
        return row["status"] if row else "pending"

    def wake_get(self, batch_id: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM wake_outbox WHERE batch_id=?", (batch_id,)
            ).fetchone()
        return dict(row) if row else None

    def wake_due(self, now: float) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM wake_outbox WHERE status='pending' "
                "AND next_retry_at<=? ORDER BY created_at",
                (now,),
            ).fetchall()
        return [dict(r) for r in rows]

    def wake_mark_sent(self, batch_id: str):
        with self._lock:
            self._conn.execute(
                "UPDATE wake_outbox SET status='sent', updated_at=? WHERE batch_id=?",
                (time.time(), batch_id),
            )
            self._conn.commit()

    def wake_mark_failed(self, batch_id: str, error: str, next_retry_at: float,
                         max_attempts: int | None = None) -> str:
        """Record a failed wake attempt. Returns the new status:
        'pending' (will retry) or 'dead_letter' (attempt cap reached,
        no further retries; caller alerts)."""
        with self._lock:
            row = self._conn.execute(
                "SELECT attempts FROM wake_outbox WHERE batch_id=?", (batch_id,)
            ).fetchone()
            attempts = (int(row["attempts"]) if row else 0) + 1
            dead = bool(max_attempts) and attempts >= int(max_attempts)
            status = "dead_letter" if dead else "pending"
            self._conn.execute(
                "UPDATE wake_outbox SET attempts=?, status=?, last_error=?, "
                "next_retry_at=?, updated_at=? WHERE batch_id=?",
                (attempts, status, error, next_retry_at, time.time(), batch_id),
            )
            self._conn.commit()
        return status
