"""WeChat iLink relay: long-poll inbound, SQLite queue, wake mail, replies.

Single process, fully async: 35s long-poll and large media streaming never
block /health or /queue.
"""
from __future__ import annotations

import asyncio
import errno
import hashlib
import inspect
import json
import logging
import os
import re
import shutil
import time
import uuid
from urllib.parse import quote, urljoin

import aiohttp
from aiohttp import web

from . import __version__
from .config import Config
from .crypto_util import MalformedKeyError, StreamDecryptor, parse_aes_key, parse_hex_key
from .db import Db
from .ilink import (
    CDN_BASE,
    ILinkClient,
    ILinkError,
    SendUnknownError,
    SessionRevokedError,
    TokenExpiredError,
    validate_session,
    write_session_file,
)
from .security import (
    CdnNotAllowedError,
    bearer_ok,
    check_cdn_url,
    sanitize_filename,
    sniff_mime,
)

log = logging.getLogger("wechat-relay")

ITEM_KIND = {1: "text", 2: "image", 3: "voice", 4: "file", 5: "video"}

_IDEMPOTENCY_KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


class MediaTooLargeError(ValueError):
    pass


def valid_idempotency_key(key: str) -> bool:
    return bool(_IDEMPOTENCY_KEY_RE.match(key)) and ".." not in key


def inbound_msg_key(sender: str, msg: dict) -> str:
    """Stable dedupe key: platform msg id if present, else content hash."""
    msg_id = _first(msg, "msg_id", "message_id", "msgId", "id")
    if msg_id not in ("", None):
        return f"id:{sender}:{msg_id}"
    stamp = _first(msg, "create_time", "create_time_ms", "timestamp", "time")
    items = msg.get("item_list") or msg.get("items") or []
    canonical = json.dumps(
        {"sender": sender, "stamp": str(stamp), "items": items},
        ensure_ascii=False, sort_keys=True, default=str,
    )
    return "hash:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _first(d: dict, *keys, default=""):
    for key in keys:
        value = d.get(key)
        if value not in (None, ""):
            return value
    return default


class Relay:
    def __init__(self, config: Config, ilink=None, media_fetcher=None,
                 wake_sender=None, alert_hook=None):
        self.cfg = config
        self.data_dir = config.data_dir
        self.media_dir = os.path.join(self.data_dir, "media")
        self.tmp_dir = os.path.join(self.data_dir, "tmp")
        os.makedirs(self.media_dir, exist_ok=True)
        os.makedirs(self.tmp_dir, exist_ok=True)
        self.db = Db(os.path.join(self.data_dir, "relay.db"))
        self.session_path = os.path.join(self.data_dir, "session.json")
        self.ilink = ilink or ILinkClient(
            config.ilink_base_url, config.cdn_hosts, self.session_path
        )
        # Injectable for offline tests.
        self._media_fetcher = media_fetcher
        self._wake_sender = wake_sender
        # Alert hook (notification reserve): callable(event: dict), sync or
        # async, invoked for wake dead-letter / session revoked / disk
        # full. Events carry no secrets. Default None = structured
        # log.error("ALERT ...") only; wire a notifier at deploy time.
        self._alert_hook = alert_hook
        self._session_lock = asyncio.Lock()
        # Persisted revocation survives restart: a session known revoked
        # stays session_ok=false (import re-opens for re-import) even
        # though the stale session file still loads.
        self.session_ok = bool(getattr(self.ilink, "has_session", False)) \
            and self.db.get_meta("session_ok", "") != "0" \
            and self.db.get_meta("session_import_open", "") != "1"
        # Pre-bound owner from env (deployer-controlled) wins; never first-message.
        if config.owner_sender_id:
            self.db.bind_owner(config.owner_sender_id)
        self.started_at = time.time()
        self._wake_sent: set[str] = set()
        self._tasks: set[asyncio.Task] = set()
        self._stopping = False
        # Typing indicator: lit on inbound, refreshed while a batch is
        # unacked, cancelled on ack (queue empty) or after max duration.
        self._typing_task: asyncio.Task | None = None
        self._typing_deadline = 0.0
        self._typing_ticket = ""
        self._typing_ticket_at = 0.0
        self._typing_sender = ""
        self._typing_context = ""
        self._last_receipt_at: dict[str, float] = {}
        self._session_alerted = False
        self.last_poll_ok_at = 0.0
        self.last_inbound_at = 0.0
        self._http: aiohttp.ClientSession | None = None

    # ------------------------------------------------------------------ http
    async def _http_session(self) -> aiohttp.ClientSession:
        if self._http is None or self._http.closed:
            self._http = aiohttp.ClientSession()
        return self._http

    def set_session_ok(self, ok: bool):
        """Update + persist session validity (revoked state survives restart)."""
        self.session_ok = bool(ok)
        self.db.set_meta("session_ok", "1" if ok else "0")

    async def _alert(self, event: str, **fields):
        """Structured alert log + optional notification hook. Never raises
        and never includes secrets (callers pass ids/counts/error types)."""
        payload = {"event": event, **fields}
        log.error("ALERT %s", json.dumps(payload, ensure_ascii=False,
                                          sort_keys=True, default=str))
        if self._alert_hook is not None:
            try:
                result = self._alert_hook(payload)
                if inspect.isawaitable(result):
                    await result
            except Exception:
                log.exception("alert hook failed event=%s", event)
        # External delivery: webhook and/or wake-mail channel (batch_id
        # carries the event name so the mailbox wake is self-describing).
        if self.cfg.alert_webhook_url:
            try:
                http = await self._http_session()
                async with http.post(
                        self.cfg.alert_webhook_url, json=payload,
                        timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    await resp.read()
            except Exception:
                log.warning("alert webhook failed event=%s", event)
        if self.cfg.alert_via_wake_mail and self.cfg.wake_email_endpoint \
                and event != "backlog":
            try:
                await self._send_wake_once(f"alert-{event}")
            except Exception:
                log.warning("alert wake-mail failed event=%s", event)

    def _spawn(self, coro):
        task = asyncio.ensure_future(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    # ---------------------------------------------------------- typing
    async def _typing_once(self, status: int) -> bool:
        """Best-effort typing indicator; failure never breaks replies."""
        sender = self._typing_sender or self.db.owner_id()
        if not sender:
            return False
        context = self._typing_context or self.db.context_token(sender)
        for attempt in range(2):
            try:
                if not self._typing_ticket or \
                        time.time() - self._typing_ticket_at > 540:
                    self._typing_ticket = await self.ilink.get_typing_ticket(
                        sender, context)
                    self._typing_ticket_at = time.time()
                if not self._typing_ticket:
                    log.warning("typing: getconfig returned no ticket")
                    return False
                await self.ilink.send_typing(
                    sender, self._typing_ticket, status)
                return True
            except Exception as exc:
                # Stale ticket is the common failure: refresh once.
                self._typing_ticket = ""
                if attempt == 1:
                    log.warning("typing status=%s failed err=%s",
                                status, type(exc).__name__)
                    return False
        return False

    async def _typing_loop(self):
        try:
            while time.time() < self._typing_deadline and not self._stopping:
                await self._typing_once(1)
                await asyncio.sleep(8)
        except asyncio.CancelledError:
            raise
        finally:
            if self._typing_task is asyncio.current_task():
                self._typing_task = None

    def start_typing(self, sender: str, context_token: str = "",
                     max_s: float = 600.0):
        self._typing_sender = sender
        if context_token:
            self._typing_context = context_token
        self._typing_deadline = time.time() + max_s
        if self._typing_task is None or self._typing_task.done():
            self._typing_task = self._spawn(self._typing_loop())

    async def stop_typing(self):
        self._typing_deadline = 0.0
        task, self._typing_task = self._typing_task, None
        if task is not None and not task.done():
            task.cancel()
        await self._typing_once(2)

    # ---------------------------------------------------------- receipt
    def maybe_receipt(self, sender: str, context_token: str = "",
                      now: float | None = None) -> bool:
        """Long-task receipt: typing (default) or short text, at most once
        per receipt_window_s per sender. Failure never blocks processing."""
        now = time.time() if now is None else now
        mode = (self.cfg.receipt_mode or "typing").lower()
        if mode == "off":
            return False
        if now - self._last_receipt_at.get(sender, 0.0) < self.cfg.receipt_window_s:
            return False
        self._last_receipt_at[sender] = now
        if mode == "text":
            self._spawn(self._receipt_text(sender, context_token))
        else:
            self.start_typing(sender, context_token)
        return True

    async def _receipt_text(self, sender: str, context_token: str):
        try:
            await self.ilink.send_text(
                sender, self.cfg.receipt_text or "收到", context_token)
        except Exception as exc:  # receipt failure must not block
            log.warning("receipt text failed err=%s", type(exc).__name__)

    # ---------------------------------------------------------- backlog
    def oldest_unacked_age_s(self, now: float | None = None) -> float:
        now = time.time() if now is None else now
        oldest = self.db.oldest_unacked()
        return max(0.0, now - oldest["created_at"]) if oldest else 0.0

    async def check_backlog(self, now: float | None = None) -> bool:
        """Alert (once per cooldown) when unacked age/depth exceeds
        thresholds. Alert wake mail body carries only batch_id."""
        now = time.time() if now is None else now
        depth = self.db.queue_depth()
        oldest = self.db.oldest_unacked()
        age = max(0.0, now - oldest["created_at"]) if oldest else 0.0
        over = bool(oldest) and (
            age > self.cfg.backlog_age_threshold_s
            or depth > self.cfg.backlog_depth_threshold)
        if not over:
            if depth == 0:
                self.db.set_meta("backlog_last_alert_at", "0")
            return False
        last = float(self.db.get_meta("backlog_last_alert_at", "0") or 0)
        if now - last < self.cfg.backlog_alert_cooldown_s:
            return False
        self.db.set_meta("backlog_last_alert_at", str(now))
        await self._alert("backlog", queue_depth=depth,
                          oldest_unacked_age_s=int(age),
                          batch_id=oldest["batch_id"])
        # Re-wake once (age threshold >= wake dedup window by default, so
        # this never duplicates a wake inside the dedup window).
        row = self.db.wake_get(oldest["batch_id"])
        last_wake = row["updated_at"] if row else 0
        if now - last_wake >= self.cfg.wake_dedup_window_s:
            try:
                await self._send_wake_once(oldest["batch_id"])
                self.db.wake_mark_sent(oldest["batch_id"])
            except Exception as exc:
                log.warning("backlog alert wake failed err=%s",
                            type(exc).__name__)
        return True

    def _cap_text(self, text: str) -> tuple[str, bool, int]:
        cap = self.cfg.batch_text_max_chars
        if cap > 0 and len(text) > cap:
            return text[:cap] + f"\n[已截断：原文 {len(text)} 字，仅保留前 {cap} 字]", True, len(text)
        return text, False, len(text)

    # --------------------------------------------------------------- inbound
    async def process_message(self, msg: dict) -> str | None:
        """Process one inbound message. Returns batch_id or None (pending)."""
        if not isinstance(msg, dict):
            return None
        sender = str(_first(msg, "from_user_id", "from", "sender_id", "user_id"))
        if not sender:
            return None
        msg_key = inbound_msg_key(sender, msg)
        if self.db.is_seen(msg_key):
            return None  # duplicate delivery: no re-queue, no re-wake
        context_token = str(_first(msg, "context_token"))
        owner = self.db.owner_id()
        if not owner or sender != owner:
            # No owner yet (awaiting pre-bind/confirm) or non-owner:
            # pending only, never queued, never woken, never auto-bound.
            self.db.note_pending(sender)
            self.db.mark_seen(msg_key)
            return None
        if context_token:
            self.db.set_context_token(sender, context_token)
        # Meaningless message (no text/transcript/media): no queue, no wake.
        _items = msg.get("item_list") or msg.get("items") or []
        _meaningful = False
        if isinstance(_items, list):
            for _it in _items:
                if not isinstance(_it, dict):
                    continue
                _kind = ITEM_KIND.get(_it.get("type", _it.get("item_type")))
                if _kind in ("image", "voice", "file", "video"):
                    _meaningful = True
                elif _kind == "text" and str(
                        _first(_it.get("text_item") or {}, "text")
                        or _first(_it, "text")).strip():
                    _meaningful = True
        if not _meaningful:
            self.db.mark_seen(msg_key)
            return None
        # Receipt immediately (typing/text, once per window), before media
        # ingest / wake, so the owner sees it while the client starts up.
        self.maybe_receipt(sender, context_token)

        # Batch merge: a burst within the merge window joins the open
        # unacked batch (stable batch_id, one wake, queue pulls all at
        # once). Media ingest needs the final batch_id up front.
        now = time.time()
        open_batch = None
        if self.cfg.batch_merge_window_s > 0:
            open_batch = self.db.recent_open_batch(
                sender, now - self.cfg.batch_merge_window_s)
        batch_id = open_batch["batch_id"] if open_batch else uuid.uuid4().hex
        items = msg.get("item_list") or msg.get("items") or []
        if not isinstance(items, list):
            items = []
        texts: list[str] = []
        media_refs: list[str] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            kind = ITEM_KIND.get(item.get("type", item.get("item_type")))
            if kind == "text":
                text_item = item.get("text_item") or {}
                text = _first(text_item, "text") or _first(item, "text")
                if text:
                    texts.append(str(text))
            elif kind in ("image", "voice", "file", "video"):
                if kind == "voice":
                    voice_item = item.get("voice_item") or {}
                    transcript = _first(voice_item, "text", "transcript")
                    if transcript:
                        texts.append(str(transcript))
                media_id = await self._ingest_media(batch_id, kind, item)
                if media_id:
                    media_refs.append(media_id)
        text = "\n".join(texts)
        if open_batch and self.db.append_to_batch(
                batch_id, text, media_refs, now,
                text_max_chars=self.cfg.batch_text_max_chars):
            self.db.mark_seen(msg_key)
            return batch_id  # merged: no second wake (dedup window)
        text, truncated, orig_chars = self._cap_text(text)
        payload = {
            "sender_id": sender,
            "text": text,
            "text_truncated": truncated,
            "text_original_chars": orig_chars,
            "media_ids": media_refs,
            "received_at": now,
            "messages": [{"text": text, "media_ids": media_refs,
                          "received_at": now}],
            "message_count": 1,
        }
        # Wake row enqueued synchronously with the batch (same DB
        # transaction): a crash before the async _wake spawn can no
        # longer lose the wake; the retry loop picks the row up.
        self.db.add_batch(batch_id, payload, enqueue_wake=True)
        self.db.mark_seen(msg_key)
        self._spawn(self._wake(batch_id))
        return batch_id

    async def _ingest_media(self, batch_id: str, kind: str, item: dict) -> str | None:
        media_id = uuid.uuid4().hex
        sub = item.get(f"{kind}_item") or {}
        media = sub.get("media") or item.get("media") or {}
        filename = sanitize_filename(
            _first(sub, "file_name", "filename") or _first(item, "file_name"),
            fallback=f"{kind}-{media_id[:8]}",
        )
        encrypt_param = str(
            _first(media, "encrypt_query_param", "encrypted_query_param")
            or _first(sub, "encrypt_query_param")
        )
        aes_key_wire = str(_first(media, "aes_key"))
        record = {
            "media_id": media_id, "batch_id": batch_id, "kind": kind,
            "filename": filename,
        }
        # Strict key validation first; malformed keys never crash the loop
        # and the key value itself is never logged.
        try:
            if aes_key_wire:
                key = parse_aes_key(aes_key_wire)
            elif item.get("aeskey") or sub.get("aeskey"):
                key = parse_hex_key(item.get("aeskey") or sub.get("aeskey"))
            else:
                raise MalformedKeyError("missing aes_key")
        except MalformedKeyError:
            log.warning("rejected media with malformed aes_key kind=%s", kind)
            record.update(status="rejected", note="malformed aes_key")
            self.db.add_media(record)
            return media_id

        # Media dedup: same CDN object already stored -> reuse, no re-download.
        existing = self.db.find_stored_media_by_encrypt_param(encrypt_param)
        if existing and existing.get("path") and os.path.exists(existing["path"]):
            record.update(size=existing.get("size", 0), md5=existing.get("md5", ""),
                          mime=existing.get("mime", "application/octet-stream"),
                          path=existing["path"], status="stored", note="deduped")
            self.db.add_media(record, aes_key_wire, encrypt_param)
            return media_id

        # Disk-full gate: DB watermark AND actual free space (the volume
        # may be filled by other things; DB accounting alone is not
        # enough). Keep at least disk_reserve_bytes free.
        try:
            free_bytes = shutil.disk_usage(self.data_dir).free
        except OSError:
            free_bytes = None
        if self.db.media_total_bytes() >= self.cfg.media_watermark_bytes or (
            free_bytes is not None
            and free_bytes < self.cfg.disk_reserve_bytes
        ):
            log.warning("media watermark/disk reserve reached; metadata only")
            record.update(status="not_downloaded", note="中继盘满未下载")
            self.db.add_media(record, aes_key_wire, encrypt_param)
            await self._alert("disk_full", kind=kind,
                              media_id=media_id, batch_id=batch_id)
            return media_id

        # Download URL: video must use encrypt_query_param, never full_url.
        # Without a usable full_url an empty encrypt_param would produce
        # a guaranteed-invalid encrypted_query_param= request: fail early.
        if kind != "video" and media.get("full_url"):
            url = str(media["full_url"])
        elif not encrypt_param:
            log.warning("media missing encrypt_query_param kind=%s", kind)
            record.update(status="download_failed",
                          note="missing encrypt_query_param")
            self.db.add_media(record, aes_key_wire, encrypt_param)
            return media_id
        else:
            url = f"{CDN_BASE}/download?encrypted_query_param={quote(encrypt_param, safe='')}"
        path = os.path.join(self.media_dir, media_id)
        try:
            size, md5, mime = await self._download_decrypt(url, key, path)
        except MediaTooLargeError:
            log.warning("inbound media over limit kind=%s", kind)
            if os.path.exists(path):
                os.unlink(path)
            record.update(status="not_downloaded", note="媒体超限未下载")
            self.db.add_media(record, aes_key_wire, encrypt_param)
            return media_id
        except Exception as exc:
            log.warning("media download failed kind=%s err=%s", kind, type(exc).__name__)
            if os.path.exists(path):
                os.unlink(path)
            if isinstance(exc, OSError) and exc.errno == errno.ENOSPC:
                await self._alert("disk_full", kind=kind,
                                  media_id=media_id, batch_id=batch_id)
            record.update(status="download_failed", note=type(exc).__name__)
            self.db.add_media(record, aes_key_wire, encrypt_param)
            return media_id
        record.update(size=size, md5=md5, mime=mime, path=path, status="stored")
        self.db.add_media(record, aes_key_wire, encrypt_param)
        return media_id

    async def _download_decrypt(self, url: str, key: bytes, path: str):
        check_cdn_url(url, self.cfg.cdn_hosts) if self._media_fetcher is None else None
        limit = self.cfg.max_inbound_media_bytes
        decryptor = StreamDecryptor(key)
        md5 = hashlib.md5()
        size = 0
        cipher_size = 0
        head = b""
        tmp_path = path + ".part"
        try:
            with open(tmp_path, "wb") as fh:
                async for chunk in self._fetch_chunks(url):
                    cipher_size += len(chunk)
                    if cipher_size > limit + 16:  # ciphertext cap: abort early
                        raise MediaTooLargeError("inbound media too large")
                    plain = decryptor.update(chunk)
                    if plain:
                        size += len(plain)
                        if size > limit:
                            raise MediaTooLargeError("inbound media too large")
                        fh.write(plain)
                        md5.update(plain)
                        if len(head) < 16:
                            head = (head + plain)[:16]
                tail = decryptor.finalize()
                if tail:
                    size += len(tail)
                    if size > limit:
                        raise MediaTooLargeError("inbound media too large")
                    fh.write(tail)
                    md5.update(tail)
                    if len(head) < 16:
                        head = (head + tail)[:16]
        except BaseException:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise
        os.replace(tmp_path, path)
        return size, md5.hexdigest(), sniff_mime(head)

    async def _fetch_chunks(self, url: str):
        if self._media_fetcher is not None:
            async for chunk in self._media_fetcher(url):
                yield chunk
            return
        http = await self._http_session()
        current = url
        for _hop in range(6):
            check_cdn_url(current, self.cfg.cdn_hosts)  # every hop incl. redirects
            async with http.get(
                current,
                timeout=aiohttp.ClientTimeout(total=600),
                allow_redirects=False,
            ) as resp:
                if resp.status in (301, 302, 303, 307, 308):
                    location = resp.headers.get("Location", "")
                    if not location:
                        raise ILinkError("cdn redirect without Location")
                    current = urljoin(current, location)
                    check_cdn_url(current, self.cfg.cdn_hosts)
                    continue
                resp.raise_for_status()
                async for chunk in resp.content.iter_chunked(256 * 1024):
                    yield chunk
                return
        raise ILinkError("cdn too many redirects")

    # ------------------------------------------------------------------ wake
    async def _send_wake_once(self, batch_id: str):
        """One wake attempt. Raises on failure (caller persists + retries)."""
        if self._wake_sender is not None:
            await self._wake_sender(
                {"batch_id": batch_id, "to": self.cfg.wake_email_to}
            )
            return
        if not self.cfg.wake_email_endpoint:
            raise ILinkError("wake endpoint not configured")
        http = await self._http_session()
        async with http.post(
            self.cfg.wake_email_endpoint,
            json={"batch_id": batch_id, "to": self.cfg.wake_email_to},
            headers={"Authorization": f"Bearer {self.cfg.wake_email_secret}"},
            timeout=aiohttp.ClientTimeout(total=15),
        ) as resp:
            await resp.read()
            if resp.status >= 400:
                raise ILinkError(f"wake endpoint http {resp.status}")

    async def _attempt_wake(self, batch_id: str) -> bool:
        try:
            await self._send_wake_once(batch_id)
        except Exception as exc:
            row = self.db.wake_get(batch_id) or {"attempts": 0}
            backoff = min(300.0, self.cfg.wake_retry_base_s * (2 ** row["attempts"]))
            status = self.db.wake_mark_failed(
                batch_id, type(exc).__name__, time.time() + backoff,
                max_attempts=self.cfg.wake_max_attempts)
            if status == "dead_letter":
                log.error("wake dead_letter batch=%s attempts=%s",
                          batch_id, row["attempts"] + 1)
                await self._alert(
                    "wake_dead_letter", batch_id=batch_id,
                    attempts=row["attempts"] + 1,
                    error=type(exc).__name__)
            else:
                log.warning("wake failed batch=%s; persisted for retry",
                            batch_id)
            return False
        self.db.wake_mark_sent(batch_id)
        return True

    async def _wake(self, batch_id: str):
        # Persist first: a failed/crashed wake is retried from the outbox,
        # including after restart. Already-sent batches never re-wake.
        status = self.db.wake_enqueue(batch_id)
        if status in ("sent", "dead_letter"):
            return
        await self._attempt_wake(batch_id)

    async def process_wake_outbox(self, now: float | None = None) -> int:
        """Retry due pending wakes. Returns number successfully sent."""
        now = time.time() if now is None else now
        sent = 0
        for row in self.db.wake_due(now):
            if await self._attempt_wake(row["batch_id"]):
                sent += 1
        return sent

    async def self_check(self, now: float | None = None) -> bool:
        """Alert (cooldown) when polling stalls while session looks ok."""
        now = time.time() if now is None else now
        if not self.session_ok or not self.last_poll_ok_at:
            return False
        if now - self.last_poll_ok_at < 300:
            return False
        last = float(self.db.get_meta("poll_stale_last_alert_at", "0") or 0)
        if now - last < self.cfg.backlog_alert_cooldown_s:
            return False
        self.db.set_meta("poll_stale_last_alert_at", str(now))
        await self._alert(
            "poll_stale",
            last_poll_ok_age_s=int(now - self.last_poll_ok_at))
        return True

    async def wake_retry_loop(self):
        while not self._stopping:
            try:
                await self.process_wake_outbox()
                await self.check_backlog()
                await self.self_check()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("wake retry loop error")
            await asyncio.sleep(self.cfg.wake_retry_interval_s)

    # -------------------------------------------------------------- poll loop
    async def poll_once(self) -> bool:
        """One getupdates round. Cursor advances only after every message
        in the batch was processed successfully; on failure the same
        cursor is reused next round (dedupe makes re-delivery safe)."""
        buf = self.db.get_meta("get_updates_buf", "")
        try:
            msgs, new_buf = await self.ilink.get_updates(
                buf, timeout_s=self.cfg.poll_timeout_s
            )
        except SessionRevokedError:
            self.set_session_ok(False)  # persisted; re-import re-opens
            raise
        # A forced reset (import open) must not be undone by the old
        # session still polling successfully inbound.
        if self.db.get_meta("session_import_open", "") != "1":
            self.set_session_ok(True)
        self._session_alerted = False
        self.last_poll_ok_at = time.time()
        if msgs:
            self.last_inbound_at = time.time()
        for msg in msgs:
            await self.process_message(msg)  # raises -> cursor not advanced
        if new_buf != buf:
            self.db.set_meta("get_updates_buf", new_buf)
        return True

    async def poll_loop(self):
        backoff = 1.0
        while not self._stopping:
            if not getattr(self.ilink, "has_session", False):
                await asyncio.sleep(5)
                continue
            try:
                await self.poll_once()
                backoff = 1.0
            except SessionRevokedError:
                self.set_session_ok(False)
                log.error("session revoked/expired; alert state set")
                if not self._session_alerted:
                    self._session_alerted = True
                    await self._alert("session_revoked")
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.warning("poll error; backing off %.0fs", backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)

    async def cleanup_loop(self):
        while not self._stopping:
            try:
                self.cleanup_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                # A cleanup failure must never silently kill the loop.
                log.exception("cleanup loop error; continuing")
            await asyncio.sleep(self.cfg.cleanup_interval_s)

    def cleanup_once(self, now: float | None = None) -> int:
        """Delete acked-and-retained media. Unacked media is never evicted."""
        now = time.time() if now is None else now
        removed = 0
        for media in self.db.expired_acked_media(
            self.cfg.media_retain_after_ack_s, now
        ):
            if media.get("path") and \
                    self.db.media_path_refcount(media["path"]) <= 1:
                try:
                    os.unlink(media["path"])
                except FileNotFoundError:
                    pass  # already gone; still drop the DB row
            self.db.delete_media(media["media_id"])
            self.db.delete_media_secret(media["media_id"])
            removed += 1
        self.db.retention_cleanup(
            now, self.cfg.seen_retain_days, self.cfg.acked_retain_days,
            self.cfg.outbound_retain_days)
        return removed

    async def shutdown(self):
        self._stopping = True
        for task in list(self._tasks):
            task.cancel()
        # Clean half-written temp files.
        for name in os.listdir(self.tmp_dir):
            try:
                os.unlink(os.path.join(self.tmp_dir, name))
            except OSError:
                pass
        if self._http and not self._http.closed:
            await self._http.close()
        close = getattr(self.ilink, "close", None)
        if close:
            await close()
        self.db.close()


# --------------------------------------------------------------------- helpers
async def read_body_limited(request: web.Request, limit: int) -> bytes:
    """Stream-read with real byte counting (chunked cannot bypass)."""
    chunks = []
    total = 0
    async for chunk in request.content.iter_chunked(64 * 1024):
        total += len(chunk)
        if total > limit:
            raise web.HTTPRequestEntityTooLarge(
                max_size=limit,
                actual_size=total,
                text=json.dumps({"error": "body_too_large"}),
                content_type="application/json",
            )
        chunks.append(chunk)
    return b"".join(chunks)


async def read_json_limited(request: web.Request, limit: int) -> dict:
    raw = await read_body_limited(request, limit)
    if not raw:
        return {}
    try:
        data = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        raise web.HTTPBadRequest(
            text=json.dumps({"error": "invalid_json"}),
            content_type="application/json",
        )
    return data if isinstance(data, dict) else {}


def json_response(data: dict, status: int = 200) -> web.Response:
    return web.json_response(data, status=status)


def segment_text(text: str, limit: int) -> list[str]:
    if limit <= 0:
        limit = 2000
    return [text[i:i + limit] for i in range(0, len(text), limit)] or [""]


# --------------------------------------------------------------------- handlers
def build_app(relay: Relay) -> web.Application:
    cfg = relay.cfg

    _auth_fails: dict[str, list[float]] = {}
    _ADMIN_PATHS = ("/session/import", "/session/reset",
                    "/owner/confirm", "/owner/pending")

    @web.middleware
    async def auth_middleware(request, handler):
        if request.path == "/health" and not cfg.health_require_auth:
            return await handler(request)
        auth = request.headers.get("Authorization")
        ok = bearer_ok(auth, cfg.relay_token)
        if cfg.admin_token and request.path in _ADMIN_PATHS:
            ok = bearer_ok(auth, cfg.admin_token)
        elif cfg.admin_token and bearer_ok(auth, cfg.admin_token):
            ok = True
        if not ok:
            ip = request.remote or "unknown"
            now = time.time()
            fails = [ts for ts in _auth_fails.get(ip, [])
                     if now - ts < cfg.auth_fail_window_s]
            fails.append(now)
            _auth_fails[ip] = fails
            if len(fails) > cfg.auth_fail_limit:
                return json_response({"error": "too_many_auth_failures"},
                                     status=429)
            return json_response({"error": "unauthorized"}, status=401)
        return await handler(request)

    app = web.Application(middlewares=[auth_middleware])

    async def health(request):
        try:
            disk_free = shutil.disk_usage(relay.data_dir).free
        except OSError:
            disk_free = -1
        wake = relay.db.wake_counts()
        return json_response({
            "ok": True,
            "version": __version__,
            "session_ok": relay.session_ok,
            "queue_depth": relay.db.queue_depth(),
            "oldest_unacked_age_s": int(relay.oldest_unacked_age_s()),
            "typing_active": relay._typing_task is not None
                and not relay._typing_task.done(),
            "uptime_s": int(time.time() - relay.started_at),
            "uptime": int(time.time() - relay.started_at),
            "last_poll_ok_at": int(relay.last_poll_ok_at),
            "last_inbound_at": int(relay.last_inbound_at),
            "wake_pending": wake["pending"],
            "wake_dead_letter": wake["dead_letter"],
            "disk_free_bytes": disk_free,
        })

    async def get_queue(request):
        q = request.query
        try:
            since = float(q.get("since") or 0)
        except ValueError:
            since = 0.0
        try:
            limit = max(0, int(q.get("limit") or 0))
        except ValueError:
            limit = 0
        slim = q.get("slim")
        slim = (slim.lower() in ("1", "true", "yes")) if slim is not None \
            else cfg.queue_slim_default
        batches = relay.db.unacked_batches(since=since, limit=limit)
        if slim:
            slim_batches = []
            for b in batches:
                slim_batches.append({
                    "batch_id": b.get("batch_id"),
                    "created_at": b.get("created_at"),
                    "received_at": b.get("received_at",
                                         b.get("created_at")),
                    "sender_id": b.get("sender_id"),
                    "text": b.get("text", ""),
                    "text_truncated": b.get("text_truncated", False),
                    "message_count": b.get("message_count", 1),
                    "media_ids": b.get("media_ids", []),
                    "media": [{
                        "media_id": m.get("media_id"), "kind": m.get("kind"),
                        "filename": m.get("filename"), "size": m.get("size"),
                        "status": m.get("status"),
                    } for m in b.get("media", [])],
                })
            batches = slim_batches
        return json_response({"batches": batches})

    async def ack(request):
        data = await read_json_limited(request, cfg.json_body_limit)
        batch_id = str(data.get("batch_id") or "")
        if not batch_id:
            return json_response({"error": "batch_id required"}, status=400)
        if cfg.ack_require_replied and not data.get("replied"):
            return json_response(
                {"error": "ack_requires_replied",
                 "hint": "reply first, then ack with replied=true"},
                status=409)
        exists, already = relay.db.ack(batch_id)
        if relay.db.queue_depth() == 0:
            relay._spawn(relay.stop_typing())
        return json_response({
            "ok": True, "batch_id": batch_id,
            "exists": exists, "already_acked": already,
        })

    async def typing(request):
        data = await read_json_limited(request, cfg.json_body_limit)
        status = int(data.get("status") or 1)
        owner = relay.db.owner_id()
        if not owner:
            return json_response({"error": "no owner bound yet"}, status=409)
        if status == 2:
            await relay.stop_typing()
            return json_response({"ok": True, "status": 2})
        relay.start_typing(owner, relay.db.context_token(owner))
        ok = await relay._typing_once(1)
        return json_response({"ok": ok, "status": 1},
                             status=200 if ok else 502)

    async def reply(request):
        data = await read_json_limited(request, cfg.json_body_limit)
        text = str(data.get("text") or "")
        if not text:
            return json_response({"error": "text required"}, status=400)
        owner = relay.db.owner_id()
        if not owner:
            return json_response({"error": "no owner bound yet"}, status=409)
        requested = str(data.get("sender_id") or "")
        if requested and requested != owner:
            return json_response({"error": "owner_only"}, status=403)
        sender = owner
        token = relay.db.context_token(sender)
        idem_key = request.headers.get("Idempotency-Key", "").strip()
        text_md5 = hashlib.md5(text.encode()).hexdigest()
        if idem_key:
            if not valid_idempotency_key(idem_key):
                return json_response({"error": "bad Idempotency-Key"},
                                     status=400)
            existing = relay.db.outbound_get(idem_key)
            if existing:
                if existing["md5"] and existing["md5"] != text_md5:
                    return json_response(
                        {"ok": False, "status": existing["status"],
                         "error": "idempotency_conflict", "duplicate": True},
                        status=409)
                if existing["status"] == "sent":
                    return json_response(
                        {"ok": True, "status": "sent", "duplicate": True,
                         "idempotency_key": idem_key})
                if not (existing["status"] == "failed"
                        and existing["error"] == "token_expired"):
                    return json_response(
                        {"ok": False, "status": existing["status"],
                         "error": "duplicate_not_sent", "duplicate": True},
                        status=409)
            relay.db.outbound_put(idem_key, "text", "", "received",
                                  size=len(text.encode()), md5=text_md5)
        segments = segment_text(text, cfg.text_segment_chars)
        sent = 0
        for i, segment in enumerate(segments):
            if i:
                await asyncio.sleep(1.5 + (i % 3) * 0.7)
            try:
                await relay.ilink.send_text(sender, segment, token)
                sent += 1
            except TokenExpiredError:
                if idem_key and sent == 0:
                    relay.db.outbound_put(
                        idem_key, "text", "", "failed", "token_expired",
                        size=len(text.encode()), md5=text_md5)
                return json_response(
                    {"error": "token_expired", "sent_segments": sent,
                     "retryable": sent == 0,
                     "hint": "owner must send a WeChat message first"},
                    status=409,
                )
            except (SendUnknownError, ILinkError) as exc:
                if idem_key:
                    relay.db.outbound_put(
                        idem_key, "text", "", "send_unknown",
                        type(exc).__name__,
                        size=len(text.encode()), md5=text_md5)
                return json_response(
                    {"error": "send_unknown", "sent_segments": sent,
                     "detail": type(exc).__name__},
                    status=502,
                )
        if idem_key:
            relay.db.outbound_put(idem_key, "text", "", "sent",
                                  size=len(text.encode()), md5=text_md5)
        return json_response({"ok": True, "sent_segments": sent,
                              "idempotency_key": idem_key or None})

    async def reply_media(request):
        kind = request.query.get("kind", "")
        if kind not in ("image", "file", "video", "voice"):
            return json_response(
                {"error": "kind must be image|file|video|voice"}, status=400)
        playtime_ms = 0
        if kind == "voice":
            try:
                playtime_ms = int(request.query.get("playtime_ms", ""))
            except ValueError:
                playtime_ms = 0
            if not 100 <= playtime_ms <= 120_000:
                return json_response(
                    {"error": "voice requires playtime_ms in 100..120000"},
                    status=400)
        filename = sanitize_filename(request.query.get("filename"), fallback=kind)
        owner = relay.db.owner_id()
        if not owner:
            return json_response({"error": "no owner bound yet"}, status=409)
        requested = request.query.get("sender_id") or ""
        if requested and requested != owner:
            return json_response({"error": "owner_only"}, status=403)
        sender = owner
        idem_key = request.headers.get("Idempotency-Key") or uuid.uuid4().hex
        if not valid_idempotency_key(idem_key):
            return json_response({"error": "invalid_idempotency_key"}, status=400)
        # Disk precheck before writing anything. Chunked uploads have no
        # Content-Length (None): reserve + configurable buffer (default
        # the max media size) so chunked cannot bypass the space check.
        if request.content_length is None:
            buffer = cfg.chunked_upload_buffer_bytes or cfg.max_media_bytes
            needed = cfg.disk_reserve_bytes + buffer
        else:
            needed = cfg.disk_reserve_bytes + request.content_length
        free = shutil.disk_usage(relay.data_dir).free
        if free < needed:
            return json_response({"error": "insufficient_storage"}, status=507)

        # Temp file: hashed name (key never touches the path) + O_EXCL atomic
        # create, so a key can neither traverse nor overwrite another file.
        tmp_name = hashlib.sha256(idem_key.encode("utf-8")).hexdigest() + ".bin"
        tmp_path = os.path.join(relay.tmp_dir, tmp_name)
        try:
            fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            existing = relay.db.outbound_get(idem_key)
            return json_response({
                "ok": False, "idempotency_key": idem_key,
                "status": existing["status"] if existing else "received",
                "error": "in_progress", "duplicate": True,
            }, status=409)
        except OSError as exc:
            if exc.errno == errno.ENOSPC:
                await relay._alert("disk_full", kind=kind)
                return json_response(
                    {"error": "insufficient_storage"}, status=507)
            raise
        size = 0
        md5 = hashlib.md5()
        try:
            with os.fdopen(fd, "wb") as fh:
                async for chunk in request.content.iter_chunked(256 * 1024):
                    size += len(chunk)
                    if size > cfg.max_media_bytes:
                        existing = relay.db.outbound_get(idem_key)
                        if not existing:
                            relay.db.outbound_put(
                                idem_key, kind, filename, "failed",
                                "media_too_large", size=size)
                        return json_response(
                            {"error": "media_too_large",
                             "max_media_bytes": cfg.max_media_bytes},
                            status=413,
                        )
                    fh.write(chunk)
                    md5.update(chunk)
            digest = md5.hexdigest()
            if kind == "voice":
                with open(tmp_path, "rb") as fh:
                    head = fh.read(16)
                # Tencent SILK: optional 0x02 STX byte + "#!SILK_V3" header.
                if not (head.startswith(b"#!SILK")
                        or head.startswith(b"\x02#!SILK")):
                    return json_response(
                        {"error": "voice payload must be Tencent SILK"},
                        status=400)
            existing = relay.db.outbound_get(idem_key)
            if existing:
                # Idempotent replay: report the REAL state, never fake success.
                if (existing["size"] and existing["size"] != size) or \
                        (existing["md5"] and existing["md5"] != digest):
                    return json_response({
                        "ok": False, "idempotency_key": idem_key,
                        "status": existing["status"],
                        "error": "idempotency_conflict", "duplicate": True,
                    }, status=409)
                if existing["status"] == "sent":
                    return json_response({
                        "ok": True, "idempotency_key": idem_key,
                        "status": "sent", "duplicate": True, "size": size,
                    })
                if existing["status"] == "failed" and \
                        existing["error"] == "token_expired":
                    # Definite non-send: context_token was expired, the
                    # message never went out. Same key + same content may
                    # retry once the token is refreshed (fall through).
                    pass
                else:
                    return json_response({
                        "ok": False, "idempotency_key": idem_key,
                        "status": existing["status"],
                        "error": "duplicate_not_sent", "duplicate": True,
                    }, status=409)
            relay.db.outbound_put(idem_key, kind, filename, "received",
                                  size=size, md5=digest)
            token = relay.db.context_token(sender)
            uploaded = await relay.ilink.upload_media(
                kind=kind, filename=filename, path=tmp_path,
                raw_size=size, raw_md5=digest, to_user_id=sender,
            )
            relay.db.outbound_put(idem_key, kind, filename, "uploaded",
                                  size=size, md5=digest)
            await relay.ilink.send_media_message(
                kind=kind, to_user_id=sender, context_token=token,
                uploaded=uploaded, playtime_ms=playtime_ms,
            )
            relay.db.outbound_put(idem_key, kind, filename, "sent",
                                  size=size, md5=digest)
            return json_response({
                "ok": True, "idempotency_key": idem_key, "status": "sent",
                "size": size,
            })
        except OSError as exc:
            if exc.errno != errno.ENOSPC:
                raise
            # Disk filled mid-write (e.g. chunked upload): 507, temp
            # file removed in finally, no fake outbound success row.
            await relay._alert("disk_full", kind=kind)
            return json_response(
                {"error": "insufficient_storage"}, status=507)
        except TokenExpiredError:
            # Expired context_token = definite non-send, not unknown.
            # Record failed/token_expired so the same Idempotency-Key
            # can retry after the token refreshes.
            relay.db.outbound_put(idem_key, kind, filename, "failed",
                                  "token_expired", size=size, md5=md5.hexdigest())
            return json_response({"error": "token_expired",
                                  "status": "failed", "retryable": True,
                                  "idempotency_key": idem_key}, status=409)
        except (SendUnknownError, ILinkError) as exc:
            log.warning("reply-media failed kind=%s err=%s: %s", kind, type(exc).__name__, exc)
            relay.db.outbound_put(idem_key, kind, filename, "send_unknown",
                                  type(exc).__name__, size=size,
                                  md5=md5.hexdigest())
            return json_response({"error": "send_unknown",
                                  "idempotency_key": idem_key}, status=502)
        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)

    async def reply_media_status(request):
        key = request.match_info["key"]
        row = relay.db.outbound_get(key)
        if not row:
            return json_response({"error": "not_found"}, status=404)
        return json_response({
            "idempotency_key": key, "kind": row["kind"],
            "filename": row["filename"], "status": row["status"],
            "error": row["error"],
        })

    async def get_media(request):
        media_id = request.match_info["media_id"]
        if not re.fullmatch(r"[A-Za-z0-9\-]{1,64}", media_id):
            return json_response({"error": "not_found"}, status=404)
        media = relay.db.get_media(media_id)
        if not media or media["status"] != "stored" or not media["path"] \
                or not os.path.exists(media["path"]):
            return json_response({"error": "not_found"}, status=404)
        path = media["path"]
        total = os.path.getsize(path)
        start, end = 0, total - 1
        status = 200
        range_header = request.headers.get("Range", "")
        match = re.fullmatch(r"bytes=(\d*)-(\d*)", range_header.strip())
        if match and (match.group(1) or match.group(2)):
            if match.group(1) == "":
                suffix = int(match.group(2))
                start = max(0, total - suffix)
            else:
                start = int(match.group(1))
                end = int(match.group(2)) if match.group(2) else total - 1
            if start > end or start >= total:
                return web.Response(
                    status=416,
                    headers={"Content-Range": f"bytes */{total}"},
                )
            end = min(end, total - 1)
            status = 206
        length = end - start + 1
        headers = {
            "Content-Type": media["mime"] or "application/octet-stream",
            "Content-Length": str(length),
            "Accept-Ranges": "bytes",
            "X-Content-Type-Options": "nosniff",
            "Content-Disposition":
                f'attachment; filename="{sanitize_filename(media["filename"])}"',
        }
        if status == 206:
            headers["Content-Range"] = f"bytes {start}-{end}/{total}"
        response = web.StreamResponse(status=status, headers=headers)
        await response.prepare(request)
        with open(path, "rb") as fh:
            fh.seek(start)
            remaining = length
            while remaining > 0:
                chunk = fh.read(min(256 * 1024, remaining))
                if not chunk:
                    break
                await response.write(chunk)
                remaining -= len(chunk)
        await response.write_eof()
        return response

    async def owner_pending(request):
        return json_response({
            "owner_bound": bool(relay.db.owner_id()),
            "pending": relay.db.list_pending(),
        })

    async def owner_confirm(request):
        data = await read_json_limited(request, cfg.json_body_limit)
        sender_id = str(data.get("sender_id") or "").strip()
        if not sender_id:
            return json_response({"error": "sender_id required"}, status=400)
        owner = relay.db.owner_id()
        if owner and owner == sender_id:
            return json_response({"ok": True, "already_bound": True})
        if owner and not data.get("force"):
            # Rebinding to a different account (owner switched WeChat)
            # requires explicit force from the bearer holder.
            return json_response({"error": "owner_already_bound"}, status=409)
        if not relay.db.is_pending(sender_id):
            return json_response({"error": "pending_sender_not_found"}, status=404)
        relay.db.bind_owner(sender_id)
        log.info("owner confirmed via /owner/confirm")
        return json_response({"ok": True, "owner_bound": True})

    async def _session_import_locked(request):
        # One-shot while the session is valid: a live session can never be
        # overwritten. Once revoked/expired (session_ok=false, persisted)
        # the import re-opens so a fresh scan can be re-imported.
        imported = relay.db.get_meta("session_imported", "") == "1"
        import_open = relay.db.get_meta("session_import_open", "") == "1"
        if relay.session_ok and not import_open \
                and (imported or os.path.exists(relay.session_path)):
            return json_response({"error": "session import closed"}, status=410)
        data = await read_json_limited(request, cfg.json_body_limit)
        session = data.get("session", data)
        error = validate_session(session)
        if error:
            # Invalid import: nothing written, import stays open for retry.
            return json_response({"error": error}, status=400)
        previous = None
        if os.path.exists(relay.session_path):
            with open(relay.session_path, "rb") as fh:
                previous = fh.read()
        try:
            write_session_file(relay.session_path, session)
        except OSError:
            return json_response({"error": "session_write_failed"}, status=500)
        load = getattr(relay.ilink, "load_session", None)
        loaded = bool(load()) if load else True
        if not loaded:
            # Roll back: restore previous file (or remove), keep import open.
            if previous is None:
                if os.path.exists(relay.session_path):
                    os.unlink(relay.session_path)
            else:
                tmp_path = relay.session_path + ".rollback"
                fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                with os.fdopen(fd, "wb") as fh:
                    fh.write(previous)
                os.replace(tmp_path, relay.session_path)
                os.chmod(relay.session_path, 0o600)
            relay.set_session_ok(False)
            return json_response({"error": "session_load_failed"}, status=400)
        relay.db.set_meta("session_imported", "1")
        relay.db.set_meta("session_import_open", "0")
        relay.set_session_ok(loaded)
        return json_response({"ok": True, "session_ok": relay.session_ok})

    async def session_import(request):
        # Serialise import/reset: no concurrent check-then-write race.
        async with relay._session_lock:
            return await _session_import_locked(request)

    async def _session_reset_locked(request):
        # Bearer-gated (auth middleware). A revoked/expired session may be
        # reset for re-import; a valid session stays one-shot unless the
        # bearer holder explicitly forces it ({"force": true}) — needed when
        # inbound still works but outbound is silently dropped by iLink
        # (seen live 2026-12-23) and only a fresh scan can recover.
        data = await read_json_limited(request, cfg.json_body_limit)
        if relay.session_ok and not data.get("force"):
            return json_response({"error": "session_still_valid"}, status=409)
        relay.db.set_meta("session_imported", "0")
        relay.db.set_meta("session_import_open", "1")
        relay.set_session_ok(False)
        log.info("session reset; import re-opened for re-import")
        return json_response(
            {"ok": True, "session_ok": False, "import_open": True})

    async def session_reset(request):
        async with relay._session_lock:
            return await _session_reset_locked(request)

    app.router.add_get("/health", health)
    app.router.add_get("/queue", get_queue)
    app.router.add_post("/queue/ack", ack)
    app.router.add_post("/typing", typing)
    app.router.add_post("/reply", reply)
    app.router.add_post("/reply-media", reply_media)
    app.router.add_get("/reply-media/{key}", reply_media_status)
    app.router.add_get("/media/{media_id}", get_media)
    app.router.add_post("/session/import", session_import)
    app.router.add_post("/session/reset", session_reset)
    app.router.add_get("/owner/pending", owner_pending)
    app.router.add_post("/owner/confirm", owner_confirm)
    app[web.AppKey("relay", Relay)] = relay
    return app


async def run() -> None:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    cfg = Config.from_env()
    if not cfg.relay_token:
        raise SystemExit("RELAY_TOKEN is required")
    relay = Relay(cfg)
    app = build_app(relay)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", cfg.port)
    await site.start()
    log.info("relay listening on port %s", cfg.port)
    poll_task = asyncio.ensure_future(relay.poll_loop())
    cleanup_task = asyncio.ensure_future(relay.cleanup_loop())
    wake_task = asyncio.ensure_future(relay.wake_retry_loop())
    try:
        await asyncio.Event().wait()
    finally:
        poll_task.cancel()
        cleanup_task.cancel()
        wake_task.cancel()
        await runner.cleanup()
        await relay.shutdown()
