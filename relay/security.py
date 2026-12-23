"""Filename sanitisation, MIME sniffing, CDN allowlist, auth compare."""
from __future__ import annotations

import hmac
import re
from urllib.parse import urlparse

_UNSAFE = re.compile(r"[^A-Za-z0-9._\- ]+")


def sanitize_filename(name: str | None, fallback: str = "file") -> str:
    """Strip path traversal, header injection and control characters."""
    if not name:
        return fallback
    # Drop any directory components (both separators).
    base = str(name).replace("\\", "/").split("/")[-1]
    base = base.replace("\r", "").replace("\n", "").replace('"', "")
    base = "".join(ch for ch in base if ord(ch) >= 0x20 and ord(ch) != 0x7F)
    base = _UNSAFE.sub("_", base).strip(" .")
    if not base or base in {".", ".."}:
        return fallback
    return base[:128]


def sniff_mime(head: bytes) -> str:
    """Sniff MIME from magic bytes; never trust the extension."""
    if head.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if head.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if head.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        return "image/webp"
    if head[4:8] == b"ftyp":
        return "video/mp4"
    if head.startswith(b"%PDF"):
        return "application/pdf"
    if head.startswith(b"PK\x03\x04"):
        return "application/zip"
    if head.startswith(b"#!SILK"):
        return "audio/silk"
    if head.startswith(b"ID3") or head[:2] == b"\xff\xfb":
        return "audio/mpeg"
    if head[:4] == b"RIFF" and head[8:12] == b"WAVE":
        return "audio/wav"
    return "application/octet-stream"


class CdnNotAllowedError(ValueError):
    pass


def check_cdn_url(url: str, allowed_hosts) -> str:
    """SSRF guard: only official CDN hosts over https."""
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    if parsed.scheme != "https" or host not in allowed_hosts:
        raise CdnNotAllowedError("cdn host not allowed")
    return url


def bearer_ok(header_value: str | None, expected_token: str) -> bool:
    if not expected_token or not header_value:
        return False
    prefix = "Bearer "
    if not header_value.startswith(prefix):
        return False
    supplied = header_value[len(prefix):]
    # Compare as bytes: hmac.compare_digest(str, str) raises TypeError on
    # non-ASCII input, which would turn a bad Authorization header into
    # 500. surrogatepass also covers lone surrogates from header decoding.
    return hmac.compare_digest(
        supplied.encode("utf-8", "surrogatepass"),
        expected_token.encode("utf-8", "surrogatepass"))
