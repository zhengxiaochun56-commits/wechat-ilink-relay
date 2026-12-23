"""iLink bot API client (defensive field handling).

NOTE: exact JSON shapes follow public iLink plugin conventions and have NOT
been verified against a real account in this round. See COMPLETION.md for the
list of fields to confirm during deployment integration.
"""
from __future__ import annotations

import base64
import hashlib
import json
import logging
import os
import random
import secrets
import time
import uuid
from urllib.parse import quote, urljoin, urlparse

import aiohttp

from .crypto_util import encrypt_bytes, key_to_wire, new_media_key, pkcs7_padded_size
from .security import CdnNotAllowedError, check_cdn_url

CDN_BASE = "https://novac2c.cdn.weixin.qq.com/c2c"
MEDIA_TYPE = {"image": 1, "video": 2, "file": 3, "voice": 4}
ITEM_TYPE = {"text": 1, "image": 2, "voice": 3, "file": 4, "video": 5}
# Live-verified client shape (openclaw-weixin conventions): every POST body
# carries base_info.channel_version and every request an X-WECHAT-UIN header;
# media items without encrypt_type=1 are silently dropped by the client
# (sendmessage returns success but nothing shows) — seen live 2026-12-23.
CHANNEL_VERSION = "2.4.10"
BASE_INFO = {"channel_version": CHANNEL_VERSION}
log = logging.getLogger("wechat-relay")


class ILinkError(Exception):
    pass


class TokenExpiredError(ILinkError):
    pass


class SendUnknownError(ILinkError):
    pass


class SessionRevokedError(ILinkError):
    pass


def _looks_token_expired(data: dict) -> bool:
    text = json.dumps(data, ensure_ascii=False).lower()
    return "context_token" in text and ("expir" in text or "invalid" in text)


def _looks_session_revoked(status: int, data: dict) -> bool:
    if status in (401, 403):
        return True
    text = json.dumps(data, ensure_ascii=False).lower()
    return "session" in text and ("expir" in text or "invalid" in text or "revok" in text)


class ILinkClient:
    def __init__(self, base_url: str, cdn_hosts, session_path: str):
        self.base_url = base_url.rstrip("/")
        self.cdn_hosts = cdn_hosts
        self.session_path = session_path
        self._http: aiohttp.ClientSession | None = None
        self.bot_token = ""
        self.load_session()

    def load_session(self) -> bool:
        try:
            with open(self.session_path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
        except (OSError, ValueError):
            return False
        if isinstance(data, dict):
            for key in ("bot_token", "token", "access_token"):
                if data.get(key):
                    self.bot_token = str(data[key])
                    return True
        return False

    @property
    def has_session(self) -> bool:
        return bool(self.bot_token)

    async def _session(self) -> aiohttp.ClientSession:
        if self._http is None or self._http.closed:
            self._http = aiohttp.ClientSession()
        return self._http

    async def close(self):
        if self._http and not self._http.closed:
            await self._http.close()

    def _headers(self) -> dict:
        uin = str(random.randint(0, 0xFFFFFFFF))
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0 (Linux; Android 14) MicroMessenger/8.0.49",
            "AuthorizationType": "ilink_bot_token",
            "X-WECHAT-UIN": base64.b64encode(uin.encode()).decode(),
        }
        if self.bot_token:
            headers["Authorization"] = f"Bearer {self.bot_token}"
        return headers

    async def _post_json(self, path: str, payload: dict, timeout_s: float = 40.0) -> dict:
        payload = {**payload, "base_info": BASE_INFO}
        http = await self._session()
        try:
            async with http.post(
                self.base_url + path,
                json=payload,
                headers=self._headers(),
                timeout=aiohttp.ClientTimeout(total=timeout_s),
            ) as resp:
                text = await resp.text()
                try:
                    data = json.loads(text) if text else {}
                except ValueError:
                    data = {"raw": text[:500]}
                if not isinstance(data, dict):
                    data = {"data": data}
                if _looks_session_revoked(resp.status, data):
                    raise SessionRevokedError("session revoked or expired")
                if _looks_token_expired(data):
                    raise TokenExpiredError("context_token expired")
                if resp.status >= 400:
                    raise ILinkError(f"ilink {path} http {resp.status}")
                ret = data.get("ret", data.get("errcode", 0))
                if ret not in (0, None, "0"):
                    raise ILinkError(f"ilink {path} ret={ret}")
                return data
        except (TokenExpiredError, SessionRevokedError, ILinkError):
            raise
        except Exception as exc:  # network ambiguity: may or may not have sent
            raise SendUnknownError(f"ilink {path} transport error") from exc

    # -- inbound ------------------------------------------------------------
    async def get_updates(self, buf: str, timeout_s: float = 35.0) -> tuple[list, str]:
        data = await self._post_json(
            "/ilink/bot/getupdates",
            {"get_updates_buf": buf or ""},
            timeout_s=timeout_s + 10,
        )
        msgs = data.get("msgs") or data.get("messages") or data.get("data") or []
        if not isinstance(msgs, list):
            msgs = []
        new_buf = str(data.get("get_updates_buf") or data.get("buf") or buf or "")
        return msgs, new_buf

    # -- outbound text --------------------------------------------------------
    async def send_text(self, to_user_id: str, text: str, context_token: str = ""):
        payload = {
            "msg": {
                "from_user_id": "",
                "to_user_id": to_user_id,
                "client_id": uuid.uuid4().hex,
                "message_type": 2,
                "message_state": 2,
                "context_token": context_token,
                "item_list": [
                    {"type": ITEM_TYPE["text"], "text_item": {"text": text}}
                ],
            }
        }
        await self._post_json("/ilink/bot/sendmessage", payload)

    # -- typing indicator -------------------------------------------------------
    async def get_typing_ticket(self, user_id: str, context_token: str = "") -> str:
        data = await self._post_json(
            "/ilink/bot/getconfig",
            {"ilink_user_id": user_id, "context_token": context_token},
            timeout_s=15.0,
        )
        return str(data.get("typing_ticket") or "")

    async def send_typing(self, user_id: str, typing_ticket: str, status: int):
        # status: 1 = typing, 2 = cancel
        await self._post_json(
            "/ilink/bot/sendtyping",
            {
                "ilink_user_id": user_id,
                "typing_ticket": typing_ticket,
                "status": int(status),
            },
            timeout_s=15.0,
        )

    # -- outbound media ---------------------------------------------------------
    async def upload_media(self, *, kind: str, filename: str, path: str,
                           raw_size: int, raw_md5: str, to_user_id: str) -> dict:
        """getuploadurl + streaming encrypted CDN upload. Returns wire fields."""
        key = new_media_key()
        filekey = secrets.token_hex(16)
        cipher_size = pkcs7_padded_size(raw_size)
        _t0 = time.monotonic()
        data = await self._post_json(
            "/ilink/bot/getuploadurl",
            {
                "filekey": filekey,
                "media_type": MEDIA_TYPE[kind],
                "to_user_id": to_user_id,
                "rawsize": raw_size,
                "rawfilemd5": raw_md5,
                "filesize": cipher_size,
                "no_need_thumb": True,
                "aeskey": key.hex(),
            },
        )
        upload_url = (
            data.get("upload_full_url")
            or data.get("upload_url")
            or data.get("url")
            or ""
        )
        if not upload_url:
            param = data.get("upload_param") or data.get("encrypted_query_param") or ""
            if not param:
                raise ILinkError("getuploadurl: no upload url/param in response")
            upload_url = (
                f"{CDN_BASE}/upload?encrypted_query_param={quote(str(param), safe='')}"
                f"&filekey={filekey}"
            )
        check_cdn_url(upload_url, self.cdn_hosts)
        log.info("getuploadurl %.2fs host=%s", time.monotonic()-_t0, urlparse(upload_url).hostname)

        http = await self._session()
        encrypted_param = ""
        with open(path, "rb") as fh:
            ciphertext = encrypt_bytes(key, fh.read()); assert len(ciphertext) == cipher_size
        try:
            url = upload_url
            for _hop in range(6):
                check_cdn_url(url, self.cdn_hosts)  # every hop, incl. redirects
                async with http.post(
                    url,
                    data=ciphertext,
                    headers={"Content-Type": "application/octet-stream", "Content-Length": str(cipher_size)},
                    timeout=aiohttp.ClientTimeout(total=600),
                    allow_redirects=False,
                ) as resp:
                    resp_body = await resp.read()
                    if resp.status in (301, 302, 303, 307, 308):
                        location = resp.headers.get("Location", "")
                        if not location:
                            raise ILinkError("cdn upload redirect without Location")
                        if resp.status not in (307, 308):
                            raise ILinkError(
                                f"cdn upload redirect {resp.status} not replayable")
                        url = urljoin(url, location)
                        check_cdn_url(url, self.cdn_hosts)
                        continue
                    if resp.status >= 400:
                        snippet = resp_body[:300].decode("utf-8", "replace"); raise ILinkError(f"cdn upload http {resp.status} body={snippet!r}")
                    encrypted_param = resp.headers.get("x-encrypted-param", "")
                    break
            else:
                raise ILinkError("cdn upload too many redirects")
        except (ILinkError, CdnNotAllowedError):
            raise
        except Exception as exc:
            raise SendUnknownError("cdn upload transport error") from exc
        log.info("cdn upload total %.2fs size=%s", time.monotonic()-_t0, cipher_size)
        if not encrypted_param:
            raise SendUnknownError("cdn upload: missing x-encrypted-param")
        return {
            "encrypt_query_param": encrypted_param,
            "aes_key_wire": key_to_wire(key),
            "cipher_size": cipher_size,
            "raw_size": raw_size,
            "raw_md5": raw_md5,
            "filename": filename,
        }

    async def send_media_message(self, *, kind: str, to_user_id: str,
                                 context_token: str, uploaded: dict,
                                 playtime_ms: int = 0):
        media = {
            "encrypt_query_param": uploaded["encrypt_query_param"],
            "aes_key": uploaded["aes_key_wire"],
            "encrypt_type": 1,
        }
        if kind == "image":
            item = {
                "type": ITEM_TYPE["image"],
                "image_item": {"media": media, "mid_size": uploaded["cipher_size"]},
            }
        elif kind == "video":
            item = {
                "type": ITEM_TYPE["video"],
                "video_item": {"media": media, "video_size": uploaded["cipher_size"]},
            }
        elif kind == "voice":
            # Native voice bubble: payload must be Tencent SILK (encode_type
            # 6 = SILK, 24 kHz mono s16le source; shape per wechat-bridge
            # _media_item). playtime is milliseconds. Note: the iLink
            # channel has been observed silently dropping outbound voice
            # items (API success, client never renders) — delivery must be
            # confirmed by the recipient, never assumed from "sent".
            item = {
                "type": ITEM_TYPE["voice"],
                "voice_item": {
                    "media": media,
                    "encode_type": 6,
                    "bits_per_sample": 16,
                    "sample_rate": 24000,
                    "playtime": int(playtime_ms),
                },
            }
        else:  # file
            item = {
                "type": ITEM_TYPE["file"],
                "file_item": {
                    "media": media,
                    "file_name": uploaded["filename"],
                    "md5": uploaded.get("raw_md5", ""),
                    "len": str(uploaded["raw_size"]),
                },
            }
        payload = {
            "msg": {
                "from_user_id": "",
                "to_user_id": to_user_id,
                "client_id": uuid.uuid4().hex,
                "message_type": 2,
                "message_state": 2,
                "context_token": context_token,
                "item_list": [item],
            }
        }
        await self._post_json("/ilink/bot/sendmessage", payload)


def md5_of_file(path: str) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(256 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


_SESSION_TOKEN_KEYS = ("bot_token", "token", "access_token")
_SESSION_STRING_KEYS = _SESSION_TOKEN_KEYS + (
    "bot_id", "user_id", "account_id", "base_url", "ilink_bot_id",
)


def validate_session(data) -> str:
    """Return '' if valid, else a short error code. Never echoes values."""
    if not isinstance(data, dict) or not data:
        return "session_not_object"
    token = ""
    for key in _SESSION_TOKEN_KEYS:
        value = data.get(key)
        if value not in (None, ""):
            if not isinstance(value, str):
                return "session_token_not_string"
            token = value
            break
    if not token.strip():
        return "session_token_missing"
    for key in _SESSION_STRING_KEYS:
        value = data.get(key)
        if value is not None and not isinstance(value, str):
            return "session_field_not_string"
    try:
        json.dumps(data, ensure_ascii=False)
    except (TypeError, ValueError):
        return "session_not_serializable"
    return ""


def write_session_file(path: str, data) -> None:
    """Atomic write: temp file in same dir (O_EXCL, 0600) + fsync + rename.

    On any failure the previous file (if any) is left untouched.
    """
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    payload = json.dumps(data, ensure_ascii=False).encode("utf-8")
    tmp_path = os.path.join(
        directory, f".session-{os.getpid()}-{uuid.uuid4().hex}.tmp")
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp_path, 0o600)
        os.replace(tmp_path, path)
    except BaseException:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise
    os.chmod(path, 0o600)
