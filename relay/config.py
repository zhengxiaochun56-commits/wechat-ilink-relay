"""Configuration from environment variables only. No secrets, no hardcoded addresses."""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _float_env(name: str, default: float) -> float:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _int_env(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


@dataclass
class Config:
    relay_token: str = ""
    data_dir: str = "/data"
    port: int = 8080
    max_media_bytes: int = 52428800  # 50MB, Free tier default
    max_inbound_media_bytes: int = 52428800  # inbound download cap, same default
    owner_sender_id: str = ""  # pre-bound owner (placeholder via env, never hardcode)
    wake_retry_base_s: float = 5.0
    wake_retry_interval_s: float = 30.0
    wake_max_attempts: int = 12  # then wake_outbox row -> dead_letter + alert
    disk_reserve_bytes: int = 64 * 1024 * 1024
    # Chunked /reply-media has no Content-Length: precheck free space
    # against reserve + this buffer. 0 = use max_media_bytes as buffer.
    chunked_upload_buffer_bytes: int = 0
    media_watermark_bytes: int = 400 * 1024 * 1024
    wake_email_to: str = ""  # placeholder only; never hardcode a real address
    wake_email_endpoint: str = ""
    wake_email_secret: str = ""
    ilink_base_url: str = "https://ilinkai.weixin.qq.com"
    cdn_hosts: frozenset = field(
        default_factory=lambda: frozenset({"novac2c.cdn.weixin.qq.com"})
    )
    json_body_limit: int = 256 * 1024
    text_segment_chars: int = 2000
    poll_timeout_s: float = 35.0
    cleanup_interval_s: float = 600.0
    media_retain_after_ack_s: float = 3600.0
    # --- opt4: token saving / anti-miss / receipt / self-check ---
    batch_merge_window_s: float = 10.0       # inbound merge into open batch
    wake_dedup_window_s: float = 600.0       # same batch: wake at most 1/10min
    backlog_age_threshold_s: float = 600.0   # unacked older than this alerts
    backlog_depth_threshold: int = 20        # queue depth above this alerts
    backlog_alert_cooldown_s: float = 600.0  # alert at most once per cooldown
    receipt_mode: str = "typing"             # typing | text | off
    receipt_text: str = "收到"
    receipt_window_s: float = 60.0           # receipt at most once per window
    batch_text_max_chars: int = 8000         # queue payload text cap (0=off)
    queue_slim_default: bool = False         # /queue slim fields by default
    admin_token: str = ""                    # optional: session/owner admin ops
    alert_webhook_url: str = ""              # optional: POST alert JSON here
    alert_via_wake_mail: bool = True         # alert also via wake-mail channel
    auth_fail_limit: int = 20                # failed auth per window -> 429
    auth_fail_window_s: float = 60.0
    health_require_auth: bool = False
    seen_retain_days: float = 30.0
    acked_retain_days: float = 7.0
    outbound_retain_days: float = 7.0
    ack_require_replied: bool = False        # ack must carry replied=true

    @classmethod
    def from_env(cls) -> "Config":
        extra_hosts = {
            h.strip().lower()
            for h in os.environ.get("CDN_EXTRA_HOSTS", "").split(",")
            if h.strip()
        }
        return cls(
            relay_token=os.environ.get("RELAY_TOKEN", ""),
            data_dir=os.environ.get("DATA_DIR", "/data"),
            port=_int_env("PORT", 8080),
            max_media_bytes=_int_env("MAX_MEDIA_BYTES", 52428800),
            max_inbound_media_bytes=_int_env(
                "MAX_INBOUND_MEDIA_BYTES", _int_env("MAX_MEDIA_BYTES", 52428800)
            ),
            owner_sender_id=os.environ.get("OWNER_SENDER_ID", "").strip(),
            wake_max_attempts=max(1, _int_env("WAKE_MAX_ATTEMPTS", 12)),
            disk_reserve_bytes=_int_env("DISK_RESERVE_BYTES", 64 * 1024 * 1024),
            chunked_upload_buffer_bytes=_int_env(
                "CHUNKED_UPLOAD_BUFFER_BYTES", 0),
            media_watermark_bytes=_int_env(
                "MEDIA_WATERMARK_BYTES", 400 * 1024 * 1024
            ),
            wake_email_to=os.environ.get("WAKE_EMAIL_TO", ""),
            wake_email_endpoint=os.environ.get("WAKE_EMAIL_ENDPOINT", ""),
            wake_email_secret=os.environ.get("WAKE_EMAIL_SECRET", ""),
            ilink_base_url=os.environ.get(
                "ILINK_BASE_URL", "https://ilinkai.weixin.qq.com"
            ).rstrip("/"),
            cdn_hosts=frozenset({"novac2c.cdn.weixin.qq.com"} | extra_hosts),
            text_segment_chars=_int_env("TEXT_SEGMENT_CHARS", 2000),
            batch_merge_window_s=max(0.0, _float_env("BATCH_MERGE_WINDOW_S", 10.0)),
            wake_dedup_window_s=max(0.0, _float_env("WAKE_DEDUP_WINDOW_S", 600.0)),
            backlog_age_threshold_s=max(0.0, _float_env("BACKLOG_AGE_THRESHOLD_S", 600.0)),
            backlog_depth_threshold=max(1, _int_env("BACKLOG_DEPTH_THRESHOLD", 20)),
            backlog_alert_cooldown_s=max(0.0, _float_env("BACKLOG_ALERT_COOLDOWN_S", 600.0)),
            receipt_mode=os.environ.get("RECEIPT_MODE", "typing").strip().lower() or "typing",
            receipt_text=os.environ.get("RECEIPT_TEXT", "收到"),
            receipt_window_s=max(0.0, _float_env("RECEIPT_WINDOW_S", 60.0)),
            batch_text_max_chars=max(0, _int_env("BATCH_TEXT_MAX_CHARS", 8000)),
            queue_slim_default=os.environ.get(
                "QUEUE_SLIM_DEFAULT", "").strip().lower() in ("1", "true", "yes"),
            admin_token=os.environ.get("ADMIN_TOKEN", "").strip(),
            alert_webhook_url=os.environ.get("ALERT_WEBHOOK_URL", "").strip(),
            alert_via_wake_mail=os.environ.get(
                "ALERT_VIA_WAKE_MAIL", "1").strip().lower()
                not in ("0", "false", "no"),
            auth_fail_limit=max(1, _int_env("AUTH_FAIL_LIMIT", 20)),
            auth_fail_window_s=max(1.0, _float_env("AUTH_FAIL_WINDOW_S", 60.0)),
            health_require_auth=os.environ.get(
                "HEALTH_REQUIRE_AUTH", "").strip().lower()
                in ("1", "true", "yes"),
            seen_retain_days=max(0.0, _float_env("SEEN_RETAIN_DAYS", 30.0)),
            acked_retain_days=max(0.0, _float_env("ACKED_RETAIN_DAYS", 7.0)),
            outbound_retain_days=max(
                0.0, _float_env("OUTBOUND_RETAIN_DAYS", 7.0)),
            ack_require_replied=os.environ.get(
                "ACK_REQUIRE_REPLIED", "").strip().lower()
                in ("1", "true", "yes"),
        )
