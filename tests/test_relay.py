"""Offline tests for the WeChat iLink relay. No network, no real accounts."""
import asyncio
import base64
import errno
import hashlib
import json
import os
import sys
import tempfile
import time
import types
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import aiohttp
from aiohttp import web

from relay.app import Relay, build_app, segment_text
from relay.config import Config
from relay.crypto_util import (
    MalformedKeyError,
    decrypt_bytes,
    encrypt_bytes,
    key_to_wire,
    parse_aes_key,
    parse_hex_key,
    pkcs7_padded_size,
)
from relay.ilink import (ILinkClient, ILinkError, SessionRevokedError,
                         TokenExpiredError, validate_session)
from relay.security import (
    CdnNotAllowedError,
    bearer_ok,
    check_cdn_url,
    sanitize_filename,
    sniff_mime,
)

TOKEN = "test-token-placeholder"
AUTH = {"Authorization": f"Bearer {TOKEN}"}


class FakeILink:
    has_session = True

    def __init__(self):
        self.texts = []          # (to, text)
        self.fail_on_text_call = None
        self.upload_calls = 0
        self.media_messages = []
        self.typing_calls = []   # (user_id, status)

    async def send_text(self, to, text, context_token=""):
        self.texts.append((to, text))
        if self.fail_on_text_call == len(self.texts):
            raise ILinkError("boom")

    async def upload_media(self, *, kind, filename, path, raw_size, raw_md5, to_user_id):
        self.upload_calls += 1
        with open(path, "rb") as fh:
            data = fh.read()
        assert len(data) == raw_size
        assert hashlib.md5(data).hexdigest() == raw_md5
        return {
            "encrypt_query_param": "fake-param",
            "aes_key_wire": key_to_wire(b"\x01" * 16),
            "cipher_size": pkcs7_padded_size(raw_size),
            "raw_size": raw_size,
            "raw_md5": raw_md5,
            "filename": filename,
        }

    async def send_media_message(self, *, kind, to_user_id, context_token,
                                 uploaded, playtime_ms=0):
        self.media_messages.append((kind, to_user_id, uploaded, playtime_ms))

    async def get_typing_ticket(self, user_id, context_token=""):
        return "fake-typing-ticket"

    async def send_typing(self, user_id, typing_ticket, status):
        self.typing_calls.append((user_id, status))

    def load_session(self):
        return True

    async def close(self):
        pass


class RelayTestCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.fake = FakeILink()
        self.wake_payloads = []
        self.media_plain = b"\x89PNG\r\n\x1a\n" + b"hello-media" * 10
        self.media_key = bytes(range(16))
        cipher = encrypt_bytes(self.media_key, self.media_plain)

        async def fetcher(url):
            for i in range(0, len(cipher), 7):
                yield cipher[i:i + 7]

        async def wake_sender(payload):
            self.wake_payloads.append(payload)

        cfg = Config(
            relay_token=TOKEN,
            data_dir=self.tmp.name,
            wake_email_to="wake-to-placeholder",
            text_segment_chars=10,
            owner_sender_id="owner-1",
        )
        self.cfg = cfg
        self.relay = Relay(cfg, ilink=self.fake, media_fetcher=fetcher,
                           wake_sender=wake_sender)
        self.runner = web.AppRunner(build_app(self.relay))
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await self.site.start()
        port = self.runner.addresses[0][1] if self.runner.addresses else None
        # TCPSite with port 0: get real port from server sockets
        server = self.site._server
        port = server.sockets[0].getsockname()[1]
        self.base = f"http://127.0.0.1:{port}"
        self.http = aiohttp.ClientSession()

    async def asyncTearDown(self):
        await self.http.close()
        await self.runner.cleanup()
        await self.relay.shutdown()
        self.tmp.cleanup()

    async def bind_owner(self, sender="owner-1"):
        batch = await self.relay.process_message({
            "from_user_id": sender,
            "context_token": "ctx-secret-value",
            "item_list": [{"type": 1, "text_item": {"text": "hi"}}],
        })
        await asyncio.sleep(0.05)
        return batch

    # ------------------------------------------------------------------ tests
    async def test_health_no_auth_and_minimal(self):
        async with self.http.get(self.base + "/health") as resp:
            self.assertEqual(resp.status, 200)
            data = await resp.json()
        self.assertTrue(data["ok"])
        self.assertNotIn("owner", json.dumps(data))
        self.assertNotIn(TOKEN, json.dumps(data))

    async def test_auth_401(self):
        async with self.http.get(self.base + "/queue") as resp:
            self.assertEqual(resp.status, 401)
        async with self.http.get(
            self.base + "/queue",
            headers={"Authorization": "Bearer wrong-token"},
        ) as resp:
            self.assertEqual(resp.status, 401)

    async def test_queue_ack_idempotent_and_no_secrets(self):
        batch = await self.bind_owner()
        async with self.http.get(self.base + "/queue", headers=AUTH) as resp:
            data = await resp.json()
        raw = json.dumps(data)
        self.assertNotIn("ctx-secret-value", raw)
        self.assertNotIn("context_token", raw)
        self.assertEqual(len(data["batches"]), 1)
        for _ in range(2):  # ack twice: idempotent
            async with self.http.post(
                self.base + "/queue/ack", headers=AUTH, json={"batch_id": batch}
            ) as resp:
                self.assertEqual(resp.status, 200)
                ack = await resp.json()
                self.assertTrue(ack["ok"])
        async with self.http.get(self.base + "/queue", headers=AUTH) as resp:
            data = await resp.json()
        self.assertEqual(data["batches"], [])

    async def test_wake_payload_only_batch_id(self):
        batch = await self.bind_owner()
        self.assertEqual(len(self.wake_payloads), 1)
        self.assertEqual(set(self.wake_payloads[0].keys()), {"batch_id", "to"})
        self.assertEqual(self.wake_payloads[0]["batch_id"], batch)

    async def test_non_whitelist_pending_not_queued(self):
        await self.bind_owner()
        result = await self.relay.process_message({
            "from_user_id": "stranger",
            "item_list": [{"type": 1, "text_item": {"text": "spam"}}],
        })
        self.assertIsNone(result)
        self.assertEqual(self.relay.db.queue_depth(), 1)  # only owner's

    async def test_json_body_limit_413_plain_and_chunked(self):
        big = {"batch_id": "x" * (300 * 1024)}
        async with self.http.post(
            self.base + "/queue/ack", headers=AUTH, json=big
        ) as resp:
            self.assertEqual(resp.status, 413)

        async def gen():
            yield b'{"batch_id":"'
            for _ in range(40):
                yield b"x" * 8192
            yield b'"}'

        async with self.http.post(
            self.base + "/queue/ack", headers=AUTH, data=gen()
        ) as resp:
            self.assertEqual(resp.status, 413)

    async def test_inbound_media_download_decrypt_and_range(self):
        await self.bind_owner()
        batch = await self.relay.process_message({
            "from_user_id": "owner-1",
            "context_token": "ctx-secret-value",
            "item_list": [{
                "type": 2,
                "image_item": {
                    "media": {
                        "encrypt_query_param": "param-abc",
                        "aes_key": key_to_wire(self.media_key),
                    }
                },
            }],
        })
        async with self.http.get(self.base + "/queue", headers=AUTH) as resp:
            data = await resp.json()
        raw = json.dumps(data)
        self.assertNotIn("aes_key", raw)
        self.assertNotIn("param-abc", raw)
        media = [b for b in data["batches"] if b["batch_id"] == batch][0]["media"][0]
        self.assertEqual(media["status"], "stored")
        self.assertEqual(media["mime"], "image/png")
        self.assertEqual(media["size"], len(self.media_plain))
        media_id = media["media_id"]
        async with self.http.get(
            f"{self.base}/media/{media_id}", headers=AUTH
        ) as resp:
            self.assertEqual(resp.status, 200)
            self.assertEqual(resp.headers["X-Content-Type-Options"], "nosniff")
            self.assertIn("attachment", resp.headers["Content-Disposition"])
            self.assertEqual(await resp.read(), self.media_plain)
        async with self.http.get(
            f"{self.base}/media/{media_id}",
            headers={**AUTH, "Range": "bytes=2-5"},
        ) as resp:
            self.assertEqual(resp.status, 206)
            self.assertEqual(await resp.read(), self.media_plain[2:6])
            self.assertIn("bytes 2-5/", resp.headers["Content-Range"])

    async def test_malformed_aes_key_graceful(self):
        await self.bind_owner()
        for bad in ("!!!not-base64!!!", base64.b64encode(b"short").decode(),
                    base64.b64encode(b"z" * 32).decode(), ""):
            batch = await self.relay.process_message({
                "from_user_id": "owner-1",
                "item_list": [{
                    "type": 4,
                    "file_item": {
                        "file_name": "a.txt",
                        "media": {"encrypt_query_param": "p", "aes_key": bad},
                    },
                }],
            })
            self.assertIsNotNone(batch)  # loop survives
            media = self.relay.db.media_for_batch(batch)
            self.assertEqual(media[0]["status"], "rejected")
        # Subsequent normal message still works.
        batch = await self.relay.process_message({
            "from_user_id": "owner-1",
            "item_list": [{"type": 1, "text_item": {"text": "still alive"}}],
        })
        self.assertIsNotNone(batch)

    async def test_unacked_media_never_evicted_acked_expires(self):
        await self.bind_owner()
        batch = await self.relay.process_message({
            "from_user_id": "owner-1",
            "item_list": [{
                "type": 2,
                "image_item": {"media": {
                    "encrypt_query_param": "p",
                    "aes_key": key_to_wire(self.media_key),
                }},
            }],
        })
        media_id = self.relay.db.media_for_batch(batch)[0]["media_id"]
        path = self.relay.db.get_media(media_id)["path"]
        # Far future cleanup: unacked media must survive.
        removed = self.relay.cleanup_once(now=time.time() + 10 * 365 * 86400)
        self.assertEqual(removed, 0)
        self.assertTrue(os.path.exists(path))
        # Ack, then cleanup after retain window removes it.
        self.relay.db.ack(batch)
        removed = self.relay.cleanup_once(now=time.time() + 7200)
        self.assertEqual(removed, 1)
        self.assertFalse(os.path.exists(path))

    async def test_reply_media_idempotent_and_status(self):
        await self.bind_owner()
        headers = {**AUTH, "Idempotency-Key": "key-123"}
        url = self.base + "/reply-media?kind=image&filename=pic.png"
        async with self.http.post(url, headers=headers, data=b"img-bytes") as resp:
            self.assertEqual(resp.status, 200)
            data = await resp.json()
            self.assertEqual(data["status"], "sent")
        async with self.http.post(url, headers=headers, data=b"img-bytes") as resp:
            data = await resp.json()
            self.assertTrue(data["duplicate"])
        self.assertEqual(self.fake.upload_calls, 1)  # no double send
        async with self.http.get(
            self.base + "/reply-media/key-123", headers=AUTH
        ) as resp:
            data = await resp.json()
            self.assertEqual(data["status"], "sent")
        # Temp file cleaned up.
        self.assertEqual(os.listdir(self.relay.tmp_dir), [])

    async def test_reply_media_507_low_disk(self):
        await self.bind_owner()
        self.cfg.disk_reserve_bytes = 10 ** 15  # impossible reserve
        async with self.http.post(
            self.base + "/reply-media?kind=file&filename=a.bin",
            headers={**AUTH, "Idempotency-Key": "key-507"},
            data=b"x" * 100,
        ) as resp:
            self.assertEqual(resp.status, 507)
        self.assertEqual(os.listdir(self.relay.tmp_dir), [])
        self.assertEqual(self.fake.upload_calls, 0)

    async def test_reply_media_too_large_413(self):
        await self.bind_owner()
        self.cfg.max_media_bytes = 10
        async with self.http.post(
            self.base + "/reply-media?kind=file&filename=a.bin",
            headers={**AUTH, "Idempotency-Key": "key-big"},
            data=b"x" * 100,
        ) as resp:
            self.assertEqual(resp.status, 413)
        self.assertEqual(os.listdir(self.relay.tmp_dir), [])

    async def test_health_not_blocked_during_upload(self):
        await self.bind_owner()

        async def slow_gen():
            yield b"x" * 1024
            await asyncio.sleep(0.6)
            yield b"y" * 1024

        async def upload():
            async with self.http.post(
                self.base + "/reply-media?kind=file&filename=slow.bin",
                headers={**AUTH, "Idempotency-Key": "key-slow"},
                data=slow_gen(),
            ) as resp:
                return resp.status

        task = asyncio.ensure_future(upload())
        await asyncio.sleep(0.1)
        start = time.monotonic()
        async with self.http.get(self.base + "/health") as resp:
            self.assertEqual(resp.status, 200)
        elapsed = time.monotonic() - start
        self.assertLess(elapsed, 0.5)
        self.assertEqual(await task, 200)

    async def test_text_segmentation_order_and_failure_stops(self):
        await self.bind_owner()
        async with self.http.post(
            self.base + "/reply", headers=AUTH, json={"text": "a" * 25}
        ) as resp:
            data = await resp.json()
            self.assertEqual(data["sent_segments"], 3)
        self.assertEqual([t for _, t in self.fake.texts],
                         ["a" * 10, "a" * 10, "a" * 5])
        # Failure on 2nd segment stops the rest.
        self.fake.texts.clear()
        self.fake.fail_on_text_call = 2
        async with self.http.post(
            self.base + "/reply", headers=AUTH, json={"text": "b" * 25}
        ) as resp:
            self.assertEqual(resp.status, 502)
            data = await resp.json()
            self.assertEqual(data["sent_segments"], 1)
        self.assertEqual(len(self.fake.texts), 2)  # 3rd never attempted

    async def test_session_import_once_then_410(self):
        async with self.http.post(
            self.base + "/session/import", headers=AUTH,
            json={"session": {"bot_token": "placeholder-token"}},
        ) as resp:
            self.assertEqual(resp.status, 200)
        mode = os.stat(self.relay.session_path).st_mode & 0o777
        self.assertEqual(mode, 0o600)
        async with self.http.post(
            self.base + "/session/import", headers=AUTH,
            json={"session": {"bot_token": "other"}},
        ) as resp:
            self.assertEqual(resp.status, 410)


class _FakeResp:
    def __init__(self, status=200, headers=None, body=b""):
        self.status = status
        self.headers = headers or {}
        self._body = body
        self.content = self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def read(self):
        return self._body

    def raise_for_status(self):
        if self.status >= 400:
            raise ILinkError(f"http {self.status}")

    async def iter_chunked(self, _n):
        yield self._body


class _FakeHttp:
    """Records requests; returns queued responses in order."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []
        self.closed = False

    async def close(self):
        self.closed = True

    def get(self, url, **kwargs):
        self.calls.append(("GET", url, kwargs))
        return self.responses.pop(0)

    def post(self, url, **kwargs):
        self.calls.append(("POST", url, kwargs))
        return self.responses.pop(0)


class DeepFixTestCase(unittest.IsolatedAsyncioTestCase):
    # Reuse RelayTestCase fixture without re-running its tests.
    asyncSetUp = RelayTestCase.asyncSetUp
    asyncTearDown = RelayTestCase.asyncTearDown
    bind_owner = RelayTestCase.bind_owner

    # P0-1 Idempotency-Key traversal / hashed O_EXCL temp name
    async def test_idempotency_key_traversal_rejected(self):
        await self.bind_owner()
        for bad in ("../../evil", "a/b", "..\\evil", "key with space", ""):
            headers = {**AUTH, "Idempotency-Key": bad} if bad else AUTH
            if not bad:
                continue
            async with self.http.post(
                self.base + "/reply-media?kind=file&filename=a.bin",
                headers=headers, data=b"x",
            ) as resp:
                self.assertEqual(resp.status, 400, bad)
        self.assertEqual(os.listdir(self.relay.tmp_dir), [])
        self.assertFalse(os.path.exists(os.path.join(self.tmp.name, "evil")))
        self.assertEqual(self.fake.upload_calls, 0)

    async def test_temp_file_hashed_name_during_upload(self):
        await self.bind_owner()
        key = "my-key-1"

        async def slow_gen():
            yield b"x" * 100
            await asyncio.sleep(0.4)
            yield b"y" * 100

        async def upload():
            async with self.http.post(
                self.base + "/reply-media?kind=file&filename=a.bin",
                headers={**AUTH, "Idempotency-Key": key}, data=slow_gen(),
            ) as resp:
                return resp.status

        task = asyncio.ensure_future(upload())
        await asyncio.sleep(0.15)
        names = os.listdir(self.relay.tmp_dir)
        expect = hashlib.sha256(key.encode()).hexdigest() + ".bin"
        self.assertEqual(names, [expect])
        self.assertEqual(await task, 200)

    # P0-2 owner pre-bind / confirm, no first-message binding
    async def test_no_first_message_owner_binding_confirm_flow(self):
        self.relay.db.set_meta("owner_id", "")  # simulate unbound deployment
        result = await self.relay.process_message({
            "from_user_id": "stranger", "msg_id": "m1",
            "item_list": [{"type": 1, "text_item": {"text": "hi"}}],
        })
        self.assertIsNone(result)
        self.assertEqual(self.relay.db.owner_id(), "")  # NOT auto-bound
        self.assertEqual(self.relay.db.queue_depth(), 0)
        self.assertTrue(self.relay.db.is_pending("stranger"))
        async with self.http.post(
            self.base + "/reply", headers=AUTH, json={"text": "x"}
        ) as resp:
            self.assertEqual(resp.status, 409)
        async with self.http.post(
            self.base + "/owner/confirm", headers=AUTH,
            json={"sender_id": "nobody"},
        ) as resp:
            self.assertEqual(resp.status, 404)
        async with self.http.get(self.base + "/owner/pending", headers=AUTH) as resp:
            data = await resp.json()
            self.assertFalse(data["owner_bound"])
            self.assertEqual(data["pending"][0]["sender_id"], "stranger")
        async with self.http.post(
            self.base + "/owner/confirm", headers=AUTH,
            json={"sender_id": "stranger"},
        ) as resp:
            self.assertEqual(resp.status, 200)
        # Rebind to someone else is refused.
        async with self.http.post(
            self.base + "/owner/confirm", headers=AUTH,
            json={"sender_id": "other"},
        ) as resp:
            self.assertEqual(resp.status, 409)
        batch = await self.relay.process_message({
            "from_user_id": "stranger", "msg_id": "m2",
            "item_list": [{"type": 1, "text_item": {"text": "now owner"}}],
        })
        self.assertIsNotNone(batch)
        self.assertEqual(self.relay.db.queue_depth(), 1)

    async def test_owner_prebind_from_config(self):
        cfg = Config(relay_token=TOKEN, data_dir=os.path.join(self.tmp.name, "sub"),
                     owner_sender_id="prebound-1")
        relay2 = Relay(cfg, ilink=FakeILink())
        try:
            self.assertEqual(relay2.db.owner_id(), "prebound-1")
            result = await relay2.process_message({
                "from_user_id": "stranger", "msg_id": "x1",
                "item_list": [{"type": 1, "text_item": {"text": "hi"}}],
            })
            self.assertIsNone(result)
            self.assertEqual(relay2.db.owner_id(), "prebound-1")
        finally:
            await relay2.shutdown()

    # P0-3 session import validation + rollback, retry stays open
    async def test_session_import_invalid_then_valid(self):
        for bad in ({}, {"session": {}}, {"session": {"bot_token": 123}},
                    {"session": {"foo": "bar"}}, {"session": {"bot_token": ""}}):
            async with self.http.post(
                self.base + "/session/import", headers=AUTH, json=bad
            ) as resp:
                self.assertEqual(resp.status, 400, bad)
            self.assertFalse(os.path.exists(self.relay.session_path))
        async with self.http.post(
            self.base + "/session/import", headers=AUTH,
            json={"session": {"bot_token": "placeholder-token"}},
        ) as resp:
            self.assertEqual(resp.status, 200)
        async with self.http.post(
            self.base + "/session/import", headers=AUTH,
            json={"session": {"bot_token": "other"}},
        ) as resp:
            self.assertEqual(resp.status, 410)

    def test_validate_session_unit(self):
        self.assertEqual(validate_session({"bot_token": "x"}), "")
        self.assertNotEqual(validate_session({"bot_token": 1}), "")
        self.assertNotEqual(validate_session("nope"), "")
        self.assertNotEqual(validate_session({}), "")

    # P1-4 cursor after success + inbound dedupe
    async def test_cursor_advances_only_after_success_and_dedupe(self):
        msg = {"from_user_id": "owner-1", "msg_id": "dup-1",
               "item_list": [{"type": 1, "text_item": {"text": "hello"}}]}

        async def get_updates(buf, timeout_s=35.0):
            return [msg, dict(msg)], "buf-2"

        self.relay.ilink.get_updates = get_updates
        await self.relay.poll_once()
        await asyncio.sleep(0.05)
        self.assertEqual(self.relay.db.get_meta("get_updates_buf"), "buf-2")
        self.assertEqual(self.relay.db.queue_depth(), 1)  # duplicate deduped
        self.assertEqual(len(self.wake_payloads), 1)      # woken once

        async def get_updates2(buf, timeout_s=35.0):
            return [{"from_user_id": "owner-1", "msg_id": "m-fail",
                     "item_list": []}], "buf-3"

        async def boom(_msg):
            raise RuntimeError("process failed")

        self.relay.ilink.get_updates = get_updates2
        original = self.relay.process_message
        self.relay.process_message = boom
        with self.assertRaises(RuntimeError):
            await self.relay.poll_once()
        self.assertEqual(self.relay.db.get_meta("get_updates_buf"), "buf-2")
        self.relay.process_message = original

    # P1-5 inbound media cap
    async def test_inbound_media_over_limit_not_downloaded(self):
        await self.bind_owner()
        self.cfg.max_inbound_media_bytes = 10
        batch = await self.relay.process_message({
            "from_user_id": "owner-1", "msg_id": "big-1",
            "item_list": [{
                "type": 2,
                "image_item": {"media": {
                    "encrypt_query_param": "p",
                    "aes_key": key_to_wire(self.media_key),
                }},
            }],
        })
        media = self.relay.db.media_for_batch(batch)[0]
        self.assertEqual(media["status"], "not_downloaded")
        self.assertIn("超限", media["note"])
        self.assertEqual(os.listdir(self.relay.media_dir), [])  # no .part left

    # P1-6 CDN redirect per-hop whitelist (download + upload)
    async def test_cdn_download_redirect_to_evil_rejected(self):
        self.relay._media_fetcher = None
        fake_http = _FakeHttp([
            _FakeResp(302, {"Location": "https://evil.example.com/x"}),
        ])
        self.relay._http = fake_http
        url = "https://novac2c.cdn.weixin.qq.com/c2c/download?encrypted_query_param=p"
        with self.assertRaises(CdnNotAllowedError):
            async for _chunk in self.relay._fetch_chunks(url):
                pass
        self.assertEqual(len(fake_http.calls), 1)  # evil hop never requested
        self.assertFalse(fake_http.calls[0][2]["allow_redirects"])

    async def test_cdn_upload_redirect_to_evil_rejected(self):
        client = ILinkClient("https://ilinkai.weixin.qq.com",
                             {"novac2c.cdn.weixin.qq.com"},
                             os.path.join(self.tmp.name, "no-session.json"))

        async def fake_post_json(path, payload, timeout_s=40.0):
            return {"upload_full_url":
                    "https://novac2c.cdn.weixin.qq.com/c2c/upload?x=1"}

        client._post_json = fake_post_json
        fake_http = _FakeHttp([
            _FakeResp(307, {"Location": "https://evil.example.com/up"}),
        ])
        client._http = fake_http
        path = os.path.join(self.tmp.name, "up.bin")
        with open(path, "wb") as fh:
            fh.write(b"data")
        with self.assertRaises(CdnNotAllowedError):
            await client.upload_media(kind="file", filename="up.bin", path=path,
                                      raw_size=4, raw_md5="x", to_user_id="owner-1")
        self.assertEqual(len(fake_http.calls), 1)

    # P1-7 /reply + /reply-media owner only
    async def test_reply_owner_only(self):
        await self.bind_owner()
        async with self.http.post(
            self.base + "/reply", headers=AUTH,
            json={"text": "hi", "sender_id": "stranger"},
        ) as resp:
            self.assertEqual(resp.status, 403)
        self.assertEqual(self.fake.texts, [])
        async with self.http.post(
            self.base + "/reply-media?kind=file&filename=a.bin&sender_id=stranger",
            headers={**AUTH, "Idempotency-Key": "k-owner"}, data=b"x",
        ) as resp:
            self.assertEqual(resp.status, 403)
        self.assertEqual(self.fake.upload_calls, 0)
        async with self.http.post(
            self.base + "/reply", headers=AUTH,
            json={"text": "hi", "sender_id": "owner-1"},
        ) as resp:
            self.assertEqual(resp.status, 200)

    # P1-8 wake persisted + retried, survives in outbox
    async def test_wake_failure_persisted_and_retried(self):
        attempts = []

        async def flaky(payload):
            attempts.append(payload)
            if len(attempts) == 1:
                raise RuntimeError("wake endpoint down")

        self.relay._wake_sender = flaky
        batch = await self.bind_owner()
        row = self.relay.db.wake_get(batch)
        self.assertEqual(row["status"], "pending")
        self.assertEqual(row["attempts"], 1)
        self.assertGreater(row["next_retry_at"], 0)
        sent = await self.relay.process_wake_outbox(now=time.time() + 10000)
        self.assertEqual(sent, 1)
        self.assertEqual(self.relay.db.wake_get(batch)["status"], "sent")
        self.assertEqual(len(attempts), 2)
        self.assertEqual(attempts[1]["batch_id"], batch)

    # P1-9 idempotent replay never fakes success; conflict on other content
    async def test_idempotent_replay_real_status_and_conflict(self):
        await self.bind_owner()
        body = b"same-bytes"
        self.relay.db.outbound_put(
            "key-unknown", "file", "a.bin", "send_unknown",
            size=len(body), md5=hashlib.md5(body).hexdigest())
        url = self.base + "/reply-media?kind=file&filename=a.bin"
        async with self.http.post(
            url, headers={**AUTH, "Idempotency-Key": "key-unknown"}, data=body
        ) as resp:
            self.assertEqual(resp.status, 409)
            data = await resp.json()
            self.assertFalse(data["ok"])
            self.assertEqual(data["status"], "send_unknown")
            self.assertTrue(data["duplicate"])
        async with self.http.post(
            url, headers={**AUTH, "Idempotency-Key": "key-unknown"},
            data=b"different-bytes",
        ) as resp:
            self.assertEqual(resp.status, 409)
            data = await resp.json()
            self.assertFalse(data["ok"])
            self.assertEqual(data["error"], "idempotency_conflict")
        self.assertEqual(self.fake.upload_calls, 0)

    # Token-expired media: failed/token_expired, same key retries after
    # refresh; a truly sent duplicate is still blocked from re-sending.
    async def test_media_token_expired_retry_same_key(self):
        await self.bind_owner()
        body = b"retry-bytes"
        url = self.base + "/reply-media?kind=file&filename=a.bin"
        headers = {**AUTH, "Idempotency-Key": "key-token-expired"}
        orig_send = self.fake.send_media_message
        calls = {"n": 0}

        async def flaky_send(**kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise TokenExpiredError("context_token expired")
            return await orig_send(**kwargs)

        self.fake.send_media_message = flaky_send
        async with self.http.post(url, headers=headers, data=body) as resp:
            self.assertEqual(resp.status, 409)
            data = await resp.json()
            self.assertEqual(data["error"], "token_expired")
            self.assertEqual(data["status"], "failed")
            self.assertTrue(data["retryable"])
        row = self.relay.db.outbound_get("key-token-expired")
        self.assertEqual(row["status"], "failed")
        self.assertEqual(row["error"], "token_expired")
        self.assertEqual(len(self.fake.media_messages), 0)
        # Token refreshed: same key + same content retries and succeeds.
        async with self.http.post(url, headers=headers, data=body) as resp:
            self.assertEqual(resp.status, 200)
            data = await resp.json()
            self.assertTrue(data["ok"])
            self.assertEqual(data["status"], "sent")
        self.assertEqual(len(self.fake.media_messages), 1)
        # True duplicate after sent: reported, not re-sent.
        async with self.http.post(url, headers=headers, data=body) as resp:
            self.assertEqual(resp.status, 200)
            data = await resp.json()
            self.assertTrue(data["duplicate"])
            self.assertEqual(data["status"], "sent")
        self.assertEqual(len(self.fake.media_messages), 1)
        self.assertEqual(calls["n"], 2)

    # Token-saving: meaningless no wake, long-text cap, slim/since queue,
    # inbound media dedup by encrypt_query_param.
    async def test_token_saving_meaningless_and_truncation(self):
        await self.bind_owner()
        wakes = len(self.wake_payloads)
        result = await self.relay.process_message({
            "from_user_id": "owner-1", "msg_id": "m-empty",
            "item_list": [{"type": 1, "text_item": {"text": "   "}}],
        })
        self.assertIsNone(result)
        await asyncio.sleep(0.05)
        self.assertEqual(len(self.wake_payloads), wakes)
        self.relay.cfg.batch_text_max_chars = 10
        self.relay.cfg.batch_merge_window_s = 0
        batch = await self.relay.process_message({
            "from_user_id": "owner-1", "msg_id": "m-long",
            "item_list": [{"type": 1, "text_item": {"text": "x" * 50}}],
        })
        rows = [b for b in self.relay.db.unacked_batches()
                if b["batch_id"] == batch]
        self.assertTrue(rows[0]["text_truncated"])
        self.assertEqual(rows[0]["text_original_chars"], 50)
        self.assertIn("已截断", rows[0]["text"])

    async def test_queue_slim_since_limit(self):
        await self.bind_owner()
        async with self.http.get(
                self.base + "/queue?slim=1", headers=AUTH) as resp:
            data = await resp.json()
        self.assertEqual(len(data["batches"]), 1)
        self.assertNotIn("messages", data["batches"][0])
        self.assertIn("media_ids", data["batches"][0])
        self.assertIn("received_at", data["batches"][0])
        self.assertIn("created_at", data["batches"][0])
        async with self.http.get(
                self.base + "/queue?slim=1&since=9999999999",
                headers=AUTH) as resp:
            data = await resp.json()
        self.assertEqual(data["batches"], [])

    async def test_inbound_media_dedup_no_redownload(self):
        await self.bind_owner()
        self.relay.cfg.batch_merge_window_s = 0
        fetches = {"n": 0}
        orig = self.relay._media_fetcher

        async def counting(url):
            fetches["n"] += 1
            async for chunk in orig(url):
                yield chunk

        self.relay._media_fetcher = counting
        msg = {
            "from_user_id": "owner-1",
            "item_list": [{
                "type": 2,
                "image_item": {"media": {
                    "encrypt_query_param": "param-dedup",
                    "aes_key": key_to_wire(self.media_key),
                }},
            }],
        }
        await self.relay.process_message({**msg, "msg_id": "img-1"})
        await self.relay.process_message({**msg, "msg_id": "img-2"})
        self.assertEqual(fetches["n"], 1)

    # P0/P1: health fields, alert delivery, text idempotency,
    # retention cleanup, admin token, auth rate limit, ack replied.
    async def test_health_self_check_fields(self):
        await self.bind_owner()
        async with self.http.get(self.base + "/health") as resp:
            data = await resp.json()
        for field in ("version", "last_poll_ok_at", "last_inbound_at",
                      "wake_pending", "wake_dead_letter", "disk_free_bytes"):
            self.assertIn(field, data)

    async def test_alert_via_wake_mail(self):
        self.relay.cfg.wake_email_endpoint = "https://wake.placeholder/wake"
        sent = []

        async def fake_wake(batch_id):
            sent.append(batch_id)

        self.relay._send_wake_once = fake_wake
        await self.relay._alert("session_revoked")
        self.assertEqual(sent, ["alert-session_revoked"])

    async def test_text_reply_idempotency(self):
        await self.bind_owner()
        headers = {**AUTH, "Idempotency-Key": "text-key-1"}
        for _ in range(2):
            async with self.http.post(
                    self.base + "/reply", headers=headers,
                    json={"text": "hello"}) as resp:
                self.assertEqual(resp.status, 200)
        self.assertEqual(len(self.fake.texts), 1)
        async with self.http.post(
                self.base + "/reply", headers=headers,
                json={"text": "different"}) as resp:
            self.assertEqual(resp.status, 409)

    async def test_retention_cleanup(self):
        db = self.relay.db
        db.mark_seen("old-key")
        with db._lock:
            db._conn.execute(
                "UPDATE seen_messages SET seen_at=?", (time.time() - 40 * 86400,))
            db._conn.commit()
        removed = db.retention_cleanup(time.time(), 30, 7, 7)
        self.assertEqual(removed["seen"], 1)
        self.assertFalse(db.is_seen("old-key"))

    async def test_admin_token_and_ack_replied(self):
        batch = await self.bind_owner()
        self.relay.cfg.ack_require_replied = True
        async with self.http.post(
                self.base + "/queue/ack", headers=AUTH,
                json={"batch_id": batch}) as resp:
            self.assertEqual(resp.status, 409)
        async with self.http.post(
                self.base + "/queue/ack", headers=AUTH,
                json={"batch_id": batch, "replied": True}) as resp:
            self.assertEqual(resp.status, 200)

    async def test_self_check_poll_stale_alert(self):
        await self.bind_owner()
        alerts = []

        async def hook(payload):
            alerts.append(payload)

        self.relay._alert_hook = hook
        self.relay.session_ok = True
        self.relay.last_poll_ok_at = time.time() - 1000
        self.assertTrue(await self.relay.self_check())
        self.assertEqual(alerts[0]["event"], "poll_stale")
        # cooldown: no second alert
        self.assertFalse(await self.relay.self_check())

    # Session re-import: valid = one-shot 410; revoked = re-import allowed
    async def test_session_reimport_after_revocation(self):
        # 1. Import succeeds; while valid, re-import and reset are refused.
        async with self.http.post(
            self.base + "/session/import", headers=AUTH,
            json={"session": {"bot_token": "placeholder-token"}},
        ) as resp:
            self.assertEqual(resp.status, 200)
            self.assertTrue((await resp.json())["session_ok"])
        async with self.http.post(
            self.base + "/session/import", headers=AUTH,
            json={"session": {"bot_token": "other"}},
        ) as resp:
            self.assertEqual(resp.status, 410)
        async with self.http.post(
            self.base + "/session/reset", headers=AUTH, json={}
        ) as resp:
            self.assertEqual(resp.status, 409)

        # 2. Revocation via getupdates: session_ok=false, persisted.
        async def revoked(buf, timeout_s=35.0):
            raise SessionRevokedError("revoked")

        self.relay.ilink.get_updates = revoked
        with self.assertRaises(SessionRevokedError):
            await self.relay.poll_once()
        self.assertFalse(self.relay.session_ok)
        self.assertEqual(self.relay.db.get_meta("session_ok"), "0")
        async with self.http.get(self.base + "/health") as resp:
            self.assertFalse((await resp.json())["session_ok"])

        # Revoked state survives restart (new Relay on same data dir).
        relay2 = Relay(self.cfg, ilink=FakeILink())
        try:
            self.assertFalse(relay2.session_ok)
        finally:
            await relay2.shutdown()

        # 3. Unauthenticated reset/re-import are refused.
        async with self.http.post(
            self.base + "/session/reset", json={}
        ) as resp:
            self.assertEqual(resp.status, 401)
        async with self.http.post(
            self.base + "/session/import",
            json={"session": {"bot_token": "sneaky"}},
        ) as resp:
            self.assertEqual(resp.status, 401)

        # 4. Invalid re-import keeps the door open and session_ok=false.
        async with self.http.post(
            self.base + "/session/import", headers=AUTH,
            json={"session": {"bot_token": ""}},
        ) as resp:
            self.assertEqual(resp.status, 400)
        self.assertFalse(self.relay.session_ok)

        # 5. Bearer reset + re-import succeeds and recovers usability.
        async with self.http.post(
            self.base + "/session/reset", headers=AUTH, json={}
        ) as resp:
            self.assertEqual(resp.status, 200)
            self.assertTrue((await resp.json())["import_open"])
        async with self.http.post(
            self.base + "/session/import", headers=AUTH,
            json={"session": {"bot_token": "placeholder-token-2"}},
        ) as resp:
            self.assertEqual(resp.status, 200)
            self.assertTrue((await resp.json())["session_ok"])
        with open(self.relay.session_path, encoding="utf-8") as fh:
            self.assertEqual(json.load(fh)["bot_token"], "placeholder-token-2")
        async with self.http.get(self.base + "/health") as resp:
            self.assertTrue((await resp.json())["session_ok"])

        # Polling works again, and the import is one-shot closed again.
        async def ok_updates(buf, timeout_s=35.0):
            return [], "buf-after-reimport"

        self.relay.ilink.get_updates = ok_updates
        self.assertTrue(await self.relay.poll_once())
        self.assertTrue(self.relay.session_ok)
        async with self.http.post(
            self.base + "/session/import", headers=AUTH,
            json={"session": {"bot_token": "third"}},
        ) as resp:
            self.assertEqual(resp.status, 410)


class V211FixTestCase(unittest.IsolatedAsyncioTestCase):
    """v2.1.1 P0/P1/P2 fixes (BRIDGE wx-v211)."""

    asyncSetUp = RelayTestCase.asyncSetUp
    asyncTearDown = RelayTestCase.asyncTearDown
    bind_owner = RelayTestCase.bind_owner

    # P1-2 bearer_ok non-ASCII must not raise (was 500 via TypeError)
    def test_bearer_ok_non_ascii_no_raise(self):
        self.assertFalse(bearer_ok("Bearer tökén-微信", TOKEN))
        self.assertFalse(bearer_ok("Bearer \udcff\udcfe", TOKEN))
        self.assertTrue(bearer_ok("Bearer 微信-token", "微信-token"))
        self.assertTrue(bearer_ok(f"Bearer {TOKEN}", TOKEN))
        self.assertFalse(bearer_ok(None, TOKEN))
        self.assertFalse(bearer_ok("Bearer x", ""))

    # P1-3 chunked upload: reserve+buffer precheck -> 507 on low disk
    async def test_reply_media_chunked_low_disk_507(self):
        await self.bind_owner()
        self.cfg.chunked_upload_buffer_bytes = 10 ** 15  # impossible buffer

        async def gen():
            yield b"x" * 100

        async with self.http.post(
            self.base + "/reply-media?kind=file&filename=a.bin",
            headers={**AUTH, "Idempotency-Key": "key-chunked-507"},
            data=gen(),  # async generator => chunked, no Content-Length
        ) as resp:
            self.assertEqual(resp.status, 507)
        self.assertEqual(os.listdir(self.relay.tmp_dir), [])
        self.assertEqual(self.fake.upload_calls, 0)

    # P1-3 simulated ENOSPC mid-write -> 507, temp cleaned, no upload
    async def test_reply_media_enospc_507(self):
        await self.bind_owner()

        class _FullFile:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def write(self, _chunk):
                raise OSError(errno.ENOSPC, "No space left on device")

        with mock.patch("relay.app.os.fdopen", return_value=_FullFile()):
            async with self.http.post(
                self.base + "/reply-media?kind=file&filename=a.bin",
                headers={**AUTH, "Idempotency-Key": "key-enospc"},
                data=b"x" * 100,
            ) as resp:
                self.assertEqual(resp.status, 507)
                data = await resp.json()
                self.assertEqual(data["error"], "insufficient_storage")
        self.assertEqual(os.listdir(self.relay.tmp_dir), [])
        self.assertEqual(self.fake.upload_calls, 0)
        self.assertIsNone(self.relay.db.outbound_get("key-enospc"))

    # P1-4 wake_outbox cap -> dead_letter + alert, no further retries
    async def test_wake_dead_letter_after_max_attempts(self):
        self.cfg.wake_max_attempts = 2
        calls = []
        alerts = []

        async def always_fail(payload):
            calls.append(payload)
            raise RuntimeError("wake endpoint down")

        self.relay._wake_sender = always_fail
        self.relay._alert_hook = alerts.append
        batch = await self.bind_owner()  # attempt 1 via spawn
        row = self.relay.db.wake_get(batch)
        self.assertEqual((row["status"], row["attempts"]), ("pending", 1))
        sent = await self.relay.process_wake_outbox(now=time.time() + 10000)
        self.assertEqual(sent, 0)  # attempt 2 hits the cap
        row = self.relay.db.wake_get(batch)
        self.assertEqual((row["status"], row["attempts"]), ("dead_letter", 2))
        self.assertEqual([a["event"] for a in alerts], ["wake_dead_letter"])
        self.assertEqual(alerts[0]["batch_id"], batch)
        # Dead letters are never retried, even explicitly.
        sent = await self.relay.process_wake_outbox(now=time.time() + 20000)
        await self.relay._wake(batch)
        self.assertEqual(sent, 0)
        self.assertEqual(len(calls), 2)

    # P1-5 actual disk free space gate (not just DB watermark)
    async def test_inbound_media_actual_disk_full_not_downloaded(self):
        await self.bind_owner()
        alerts = []
        self.relay._alert_hook = alerts.append
        fetched = []

        async def counting_fetcher(url):
            fetched.append(url)
            yield b"cipher"

        self.relay._media_fetcher = counting_fetcher
        with mock.patch(
            "relay.app.shutil.disk_usage",
            return_value=types.SimpleNamespace(free=0),
        ):
            batch = await self.relay.process_message({
                "from_user_id": "owner-1", "msg_id": "disk-1",
                "item_list": [{
                    "type": 2,
                    "image_item": {"media": {
                        "encrypt_query_param": "p",
                        "aes_key": key_to_wire(self.media_key),
                    }},
                }],
            })
        media = self.relay.db.media_for_batch(batch)[0]
        self.assertEqual(media["status"], "not_downloaded")
        self.assertIn("盘满", media["note"])
        self.assertEqual(fetched, [])  # never downloaded
        self.assertEqual([a["event"] for a in alerts], ["disk_full"])

    # P1-5 empty encrypt_param fails early; full_url path still works
    async def test_empty_encrypt_param_early_fail(self):
        await self.bind_owner()
        fetched = []

        async def counting_fetcher(url):
            fetched.append(url)
            cipher = encrypt_bytes(self.media_key, self.media_plain)
            yield cipher

        self.relay._media_fetcher = counting_fetcher
        # Video: full_url must not be used, empty param => early fail.
        batch = await self.relay.process_message({
            "from_user_id": "owner-1", "msg_id": "vid-empty",
            "item_list": [{
                "type": 5,
                "video_item": {"media": {
                    "encrypt_query_param": "",
                    "full_url": "https://novac2c.cdn.weixin.qq.com/x",
                    "aes_key": key_to_wire(self.media_key),
                }},
            }],
        })
        media = self.relay.db.media_for_batch(batch)[-1]
        self.assertEqual(media["status"], "download_failed")
        self.assertIn("encrypt_query_param", media["note"])
        self.assertEqual(fetched, [])  # no encrypted_query_param= request
        # Image without full_url and empty param: same early fail.
        batch = await self.relay.process_message({
            "from_user_id": "owner-1", "msg_id": "img-empty",
            "item_list": [{
                "type": 2,
                "image_item": {"media": {
                    "aes_key": key_to_wire(self.media_key),
                }},
            }],
        })
        media = self.relay.db.media_for_batch(batch)[-1]
        self.assertEqual(media["status"], "download_failed")
        self.assertEqual(fetched, [])
        # Image WITH full_url and empty param still downloads via full_url.
        batch = await self.relay.process_message({
            "from_user_id": "owner-1", "msg_id": "img-full",
            "item_list": [{
                "type": 2,
                "image_item": {"media": {
                    "full_url": "https://novac2c.cdn.weixin.qq.com/y",
                    "aes_key": key_to_wire(self.media_key),
                }},
            }],
        })
        media = self.relay.db.media_for_batch(batch)[-1]
        self.assertEqual(media["status"], "stored")
        self.assertEqual(len(fetched), 1)

    # P1-6 cleanup_loop survives exceptions; unlink tolerates missing file
    async def test_cleanup_loop_exception_does_not_exit(self):
        self.cfg.cleanup_interval_s = 0.01
        calls = []

        def flaky_cleanup(now=None):
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError("cleanup boom")
            self.relay._stopping = True
            return 0

        self.relay.cleanup_once = flaky_cleanup
        await asyncio.wait_for(self.relay.cleanup_loop(), timeout=5)
        self.assertGreaterEqual(len(calls), 2)  # loop continued past error
        self.relay._stopping = False

    async def test_cleanup_once_missing_file_tolerated(self):
        await self.bind_owner()
        batch = await self.relay.process_message({
            "from_user_id": "owner-1", "msg_id": "clean-1",
            "item_list": [{
                "type": 2,
                "image_item": {"media": {
                    "encrypt_query_param": "p",
                    "aes_key": key_to_wire(self.media_key),
                }},
            }],
        })
        media_id = self.relay.db.media_for_batch(batch)[0]["media_id"]
        path = self.relay.db.get_media(media_id)["path"]
        os.unlink(path)  # file already gone before cleanup
        self.relay.db.ack(batch)
        removed = self.relay.cleanup_once(now=time.time() + 7200)
        self.assertEqual(removed, 1)
        self.assertIsNone(self.relay.db.get_media(media_id))

    # P2-7 wake_outbox row exists synchronously when add_batch returns
    async def test_add_batch_sync_enqueues_wake(self):
        batch = await self.relay.process_message({
            "from_user_id": "owner-1", "msg_id": "sync-wake-1",
            "item_list": [{"type": 1, "text_item": {"text": "hi"}}],
        })
        # No await/sleep yet: the spawned _wake task has not run, but the
        # outbox row must already be persisted (crash-safe).
        self.assertEqual(self.wake_payloads, [])
        row = self.relay.db.wake_get(batch)
        self.assertIsNotNone(row)
        self.assertEqual(row["status"], "pending")
        await asyncio.sleep(0.05)
        self.assertEqual(len(self.wake_payloads), 1)
        self.assertEqual(self.relay.db.wake_get(batch)["status"], "sent")

    # P2-8 concurrent session imports are serialised: exactly one wins
    async def test_session_import_concurrent_serialised(self):
        async def do_import(token):
            async with self.http.post(
                self.base + "/session/import", headers=AUTH,
                json={"session": {"bot_token": token}},
            ) as resp:
                await resp.read()
                return resp.status

        statuses = await asyncio.gather(
            do_import("placeholder-token-a"), do_import("placeholder-token-b"))
        self.assertEqual(sorted(statuses), [200, 410])

    # ------------------------------------------------ merged local fixes
    async def test_reply_media_voice_validation(self):
        await self.bind_owner()
        silk = b"\x02#!SILK_V3" + b"\x00" * 32
        # Missing / out-of-range playtime_ms -> 400, nothing uploaded.
        for suffix in ("", "&playtime_ms=50", "&playtime_ms=999999",
                       "&playtime_ms=abc"):
            async with self.http.post(
                self.base + "/reply-media?kind=voice&filename=v.silk" + suffix,
                headers=AUTH, data=silk,
            ) as resp:
                self.assertEqual(resp.status, 400, suffix)
        # Non-SILK payload -> 400.
        async with self.http.post(
            self.base + "/reply-media?kind=voice&filename=v.silk&playtime_ms=3000",
            headers=AUTH, data=b"not-silk-at-all",
        ) as resp:
            self.assertEqual(resp.status, 400)
        self.assertEqual(self.fake.upload_calls, 0)
        # Valid SILK + playtime -> sent, playtime passed through.
        async with self.http.post(
            self.base + "/reply-media?kind=voice&filename=v.silk&playtime_ms=3000",
            headers={**AUTH, "Idempotency-Key": "voice-1"}, data=silk,
        ) as resp:
            self.assertEqual(resp.status, 200)
        kind, _to, _uploaded, playtime = self.fake.media_messages[-1]
        self.assertEqual((kind, playtime), ("voice", 3000))

    async def test_typing_endpoint_and_health(self):
        await self.bind_owner()
        async with self.http.post(self.base + "/typing", headers=AUTH,
                                  json={"status": 1}) as resp:
            self.assertEqual(resp.status, 200)
        async with self.http.get(self.base + "/health") as resp:
            data = await resp.json()
            self.assertIn("typing_active", data)
        async with self.http.post(self.base + "/typing", headers=AUTH,
                                  json={"status": 2}) as resp:
            self.assertEqual(resp.status, 200)
        self.assertIn(("owner-1", 1), self.fake.typing_calls)
        self.assertIn(("owner-1", 2), self.fake.typing_calls)

    async def test_ilink_wire_shape_encrypt_type_and_headers(self):
        client = ILinkClient("https://ilinkai.weixin.qq.com",
                             {"novac2c.cdn.weixin.qq.com"},
                             os.path.join(self.tmp.name, "no-session.json"))
        headers = client._headers()
        self.assertEqual(headers["AuthorizationType"], "ilink_bot_token")
        self.assertTrue(headers["X-WECHAT-UIN"])
        sent = {}

        async def fake_post_json(path, payload, timeout_s=40.0):
            sent["path"] = path
            sent["payload"] = payload
            return {}

        client._post_json = fake_post_json
        uploaded = {"encrypt_query_param": "p", "aes_key_wire": "k",
                    "cipher_size": 32, "raw_size": 20, "raw_md5": "abc",
                    "filename": "v.silk"}
        await client.send_media_message(kind="voice", to_user_id="owner-1",
                                        context_token="ctx",
                                        uploaded=uploaded, playtime_ms=3000)
        msg = sent["payload"]["msg"]
        self.assertEqual(msg["from_user_id"], "")
        item = msg["item_list"][0]
        self.assertEqual(item["type"], 3)
        self.assertEqual(item["voice_item"]["media"]["encrypt_type"], 1)
        self.assertEqual(item["voice_item"]["playtime"], 3000)
        await client.send_media_message(kind="file", to_user_id="owner-1",
                                        context_token="ctx",
                                        uploaded=uploaded)
        item = sent["payload"]["msg"]["item_list"][0]
        self.assertEqual(item["file_item"]["media"]["encrypt_type"], 1)
        self.assertEqual(item["file_item"]["md5"], "abc")

    async def test_cdn_upload_content_length_header(self):
        client = ILinkClient("https://ilinkai.weixin.qq.com",
                             {"novac2c.cdn.weixin.qq.com"},
                             os.path.join(self.tmp.name, "no-session.json"))

        async def fake_post_json(path, payload, timeout_s=40.0):
            self.assertEqual(payload["media_type"], 4)  # voice upload type
            return {"upload_full_url":
                    "https://novac2c.cdn.weixin.qq.com/c2c/upload?x=1"}

        client._post_json = fake_post_json
        fake_http = _FakeHttp([
            _FakeResp(200, {"x-encrypted-param": "dl-param"}),
        ])
        client._http = fake_http
        path = os.path.join(self.tmp.name, "v.silk")
        with open(path, "wb") as fh:
            fh.write(b"x" * 20)
        result = await client.upload_media(
            kind="voice", filename="v.silk", path=path,
            raw_size=20, raw_md5="abc", to_user_id="owner-1")
        self.assertEqual(result["encrypt_query_param"], "dl-param")
        self.assertEqual(result["raw_md5"], "abc")
        _method, _url, kwargs = fake_http.calls[0]
        # Without Content-Length aiohttp streams chunked and the WeChat
        # CDN answers 500 (seen live 2026-12-23).
        self.assertEqual(kwargs["headers"]["Content-Length"],
                         str(pkcs7_padded_size(20)))


class UnitTestCase(unittest.TestCase):
    def test_aes_roundtrip_pkcs7(self):
        key = bytes(range(16))
        for data in (b"", b"a", b"0123456789abcdef", b"x" * 1000):
            cipher = encrypt_bytes(key, data)
            self.assertEqual(len(cipher), pkcs7_padded_size(len(data)))
            self.assertEqual(decrypt_bytes(key, cipher), data)

    def test_parse_aes_key_forms(self):
        key = bytes(range(16))
        self.assertEqual(parse_aes_key(key_to_wire(key)), key)          # b64(hex)
        self.assertEqual(parse_aes_key(base64.b64encode(key).decode()), key)  # b64(raw)
        self.assertEqual(parse_aes_key(key.hex()), key)                 # hex
        self.assertEqual(parse_hex_key(key.hex()), key)
        for bad in ("", "!!!", base64.b64encode(b"short").decode(),
                    base64.b64encode(b"z" * 32).decode(), "abcd", None, 123):
            with self.assertRaises(MalformedKeyError):
                parse_aes_key(bad)

    def test_filename_sanitize(self):
        self.assertEqual(sanitize_filename("../../etc/passwd"), "passwd")
        self.assertEqual(sanitize_filename('a"b\r\nContent-Type: x'), "abContent-Type_ x")
        self.assertEqual(sanitize_filename("..\\..\\win.ini"), "win.ini")
        self.assertEqual(sanitize_filename(""), "file")
        self.assertEqual(sanitize_filename("..."), "file")
        self.assertNotIn("/", sanitize_filename("a/b/c.png"))
        self.assertNotIn("\n", sanitize_filename("a\nb.png"))

    def test_cdn_whitelist(self):
        allowed = {"novac2c.cdn.weixin.qq.com"}
        ok = "https://novac2c.cdn.weixin.qq.com/c2c/download?encrypted_query_param=x"
        self.assertEqual(check_cdn_url(ok, allowed), ok)
        for bad in ("https://evil.example.com/c2c/download",
                    "http://novac2c.cdn.weixin.qq.com/c2c/download",
                    "https://novac2c.cdn.weixin.qq.com.evil.com/x"):
            with self.assertRaises(ValueError):
                check_cdn_url(bad, allowed)

    def test_sniff_mime_and_segment(self):
        self.assertEqual(sniff_mime(b"\x89PNG\r\n\x1a\nrest"), "image/png")
        self.assertEqual(sniff_mime(b"#!SILK_V3"), "audio/silk")
        self.assertEqual(sniff_mime(b"????"), "application/octet-stream")
        self.assertEqual(segment_text("abcdef", 2), ["ab", "cd", "ef"])
        self.assertEqual(segment_text("", 2), [""])


class Opt4TestCase(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = RelayTestCase.asyncSetUp
    asyncTearDown = RelayTestCase.asyncTearDown
    bind_owner = RelayTestCase.bind_owner
    async def _send(self, text, msg_id):
        return await self.relay.process_message({
            "from_user_id": "owner-1", "msg_id": msg_id,
            "context_token": "ctx",
            "item_list": [{"type": 1, "text_item": {"text": text}}]})

    async def test_burst_merges_one_batch_one_wake(self):
        batches = [await self._send(f"m{i}", f"burst-{i}") for i in range(5)]
        await asyncio.sleep(0.05)
        self.assertEqual(len(set(batches)), 1)          # stable batch_id
        self.assertEqual(len(self.wake_payloads), 1)    # one wake only
        async with self.http.get(self.base + "/queue", headers=AUTH) as r:
            data = await r.json()
        self.assertEqual(len(data["batches"]), 1)
        batch = data["batches"][0]
        self.assertEqual(batch["message_count"], 5)     # all 5 pulled at once
        self.assertEqual([m["text"] for m in batch["messages"]],
                         [f"m{i}" for i in range(5)])
        # repeat wake for same batch inside dedup window: no second mail
        await self.relay._wake(batches[0])
        self.assertEqual(len(self.wake_payloads), 1)

    async def test_empty_queue_no_wake(self):
        sent = await self.relay.process_wake_outbox()
        self.assertEqual(sent, 0)
        self.assertFalse(await self.relay.check_backlog())
        self.assertEqual(self.wake_payloads, [])

    async def test_backlog_alert_once_and_health_age(self):
        batch = await self._send("old", "old-1")
        await asyncio.sleep(0.05)
        self.assertEqual(len(self.wake_payloads), 1)
        future = time.time() + 700  # > 600s age threshold + dedup window
        alerts = []
        self.relay._alert_hook = lambda e: alerts.append(e)
        self.assertTrue(await self.relay.check_backlog(now=future))
        self.assertEqual([a["event"] for a in alerts], ["backlog"])
        self.assertEqual(len(self.wake_payloads), 2)  # one alert re-wake
        self.assertEqual(set(self.wake_payloads[-1]), {"batch_id", "to"})
        # cooldown: second check does not alert again
        self.assertFalse(await self.relay.check_backlog(now=future + 10))
        self.assertEqual(len(alerts), 1)
        self.assertGreater(self.relay.oldest_unacked_age_s(now=future), 600)
        async with self.http.get(self.base + "/health") as r:
            data = await r.json()
        for field in ("ok", "session_ok", "queue_depth", "uptime_s",
                      "oldest_unacked_age_s"):
            self.assertIn(field, data)
        self.assertEqual(data["queue_depth"], 1)
        self.assertNotIn(TOKEN, json.dumps(data))
        self.assertNotIn("owner-1", json.dumps(data))

    async def test_backlog_survives_restart(self):
        batch = await self._send("keep", "keep-1")
        await asyncio.sleep(0.05)
        relay2 = Relay(self.cfg, ilink=FakeILink(),
                       wake_sender=lambda p: asyncio.sleep(0))
        try:
            self.assertEqual(relay2.db.queue_depth(), 1)
            self.assertEqual(relay2.db.oldest_unacked()["batch_id"], batch)
            self.assertTrue(await relay2.check_backlog(
                now=time.time() + 700))
            self.assertFalse(await relay2.check_backlog(
                now=time.time() + 710))  # cooldown persisted in DB
        finally:
            relay2.db.close()

    async def test_receipt_text_once_per_window(self):
        self.cfg.receipt_mode = "text"
        for i in range(3):
            await self._send(f"r{i}", f"rcpt-{i}")
        await asyncio.sleep(0.05)
        receipts = [x for x in self.fake.texts if x[1] == "收到"]
        self.assertEqual(len(receipts), 1)  # burst: receipt only once

    async def test_receipt_failure_does_not_block(self):
        self.cfg.receipt_mode = "text"
        self.fake.fail_on_text_call = 1
        batch = await self._send("x", "rcpt-fail")
        await asyncio.sleep(0.05)
        self.assertIsNotNone(batch)
        self.assertEqual(self.relay.db.queue_depth(), 1)
        self.assertEqual(len(self.wake_payloads), 1)

    async def test_session_revoked_health_flip(self):
        async def revoked(buf, timeout_s=35.0):
            raise SessionRevokedError("revoked")
        self.relay.ilink.get_updates = revoked
        with self.assertRaises(SessionRevokedError):
            await self.relay.poll_once()
        self.assertFalse(self.relay.session_ok)
        async with self.http.get(self.base + "/health") as r:
            data = await r.json()
        self.assertFalse(data["session_ok"])


if __name__ == "__main__":
    unittest.main()
