"""AES-128-ECB + PKCS7 helpers for WeChat CDN media.

Key format rules (strict, per spec):
- media.aes_key is base64 of a 32-char hex string (16 bytes of key),
  or base64 of the raw 16 key bytes.
- image top-level aeskey is a plain 32-char hex string.
Anything else is malformed and must be rejected gracefully.
"""
from __future__ import annotations

import base64
import binascii
import os
import re
from typing import AsyncIterator

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

_HEX32 = re.compile(r"^[0-9a-fA-F]{32}$")
BLOCK = 16


class MalformedKeyError(ValueError):
    """Raised for any aes_key that does not match the strict format."""


def parse_aes_key(value) -> bytes:
    """Parse media.aes_key into 16 raw key bytes. Raises MalformedKeyError.

    Never include the offending value in the error message.
    """
    if isinstance(value, (bytes, bytearray)):
        raw = bytes(value)
        if len(raw) == 16:
            return raw
        raise MalformedKeyError("malformed aes_key")
    if not isinstance(value, str) or not value:
        raise MalformedKeyError("malformed aes_key")
    text = value.strip()
    if _HEX32.match(text):
        return bytes.fromhex(text)
    try:
        decoded = base64.b64decode(text, validate=True)
    except (binascii.Error, ValueError):
        raise MalformedKeyError("malformed aes_key") from None
    if len(decoded) == 16:
        return decoded
    if len(decoded) == 32:
        try:
            hex_text = decoded.decode("ascii")
        except UnicodeDecodeError:
            raise MalformedKeyError("malformed aes_key") from None
        if _HEX32.match(hex_text):
            return bytes.fromhex(hex_text)
    raise MalformedKeyError("malformed aes_key")


def parse_hex_key(value) -> bytes:
    """Parse a plain 32-char hex key (image top-level aeskey fallback)."""
    if isinstance(value, str) and _HEX32.match(value.strip()):
        return bytes.fromhex(value.strip())
    raise MalformedKeyError("malformed aeskey")


def pkcs7_padded_size(raw_size: int) -> int:
    return raw_size + (BLOCK - (raw_size % BLOCK))


def _ecb(key: bytes):
    return Cipher(algorithms.AES(key), modes.ECB())


def encrypt_bytes(key: bytes, data: bytes) -> bytes:
    pad = BLOCK - (len(data) % BLOCK)
    data = data + bytes([pad]) * pad
    enc = _ecb(key).encryptor()
    return enc.update(data) + enc.finalize()


def decrypt_bytes(key: bytes, data: bytes) -> bytes:
    if not data or len(data) % BLOCK:
        raise ValueError("ciphertext not block aligned")
    dec = _ecb(key).decryptor()
    plain = dec.update(data) + dec.finalize()
    return _strip_pkcs7(plain)


def _strip_pkcs7(plain: bytes) -> bytes:
    if not plain:
        raise ValueError("empty plaintext")
    pad = plain[-1]
    if pad < 1 or pad > BLOCK or plain[-pad:] != bytes([pad]) * pad:
        raise ValueError("bad PKCS7 padding")
    return plain[:-pad]


async def encrypt_file_stream(
    key: bytes, path: str, chunk_size: int = 256 * 1024
) -> AsyncIterator[bytes]:
    """Stream-encrypt a plaintext file; only one temp file ever exists."""
    enc = _ecb(key).encryptor()
    buf = b""
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(chunk_size)
            if not chunk:
                break
            buf += chunk
            whole = len(buf) - (len(buf) % BLOCK)
            if whole:
                yield enc.update(buf[:whole])
                buf = buf[whole:]
    pad = BLOCK - (len(buf) % BLOCK)
    buf = buf + bytes([pad]) * pad
    yield enc.update(buf) + enc.finalize()


class StreamDecryptor:
    """Feed ciphertext chunks, get plaintext; last block held for padding."""

    def __init__(self, key: bytes):
        self._dec = _ecb(key).decryptor()
        self._buf = b""

    def update(self, chunk: bytes) -> bytes:
        self._buf += chunk
        # Keep at least one full block buffered so padding can be stripped.
        whole = len(self._buf) - (len(self._buf) % BLOCK) - BLOCK
        if whole <= 0:
            return b""
        out = self._dec.update(self._buf[:whole])
        self._buf = self._buf[whole:]
        return out

    def finalize(self) -> bytes:
        if not self._buf or len(self._buf) % BLOCK:
            raise ValueError("ciphertext not block aligned")
        plain = self._dec.update(self._buf) + self._dec.finalize()
        self._buf = b""
        return _strip_pkcs7(plain)


def new_media_key() -> bytes:
    return os.urandom(16)


def key_to_wire(key: bytes) -> str:
    """media.aes_key wire form: base64 of the hex string."""
    return base64.b64encode(key.hex().encode("ascii")).decode("ascii")
