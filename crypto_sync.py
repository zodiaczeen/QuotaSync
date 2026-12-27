"""End-to-end encrypted, zero-config Internet room sync for QuotaSync.

Uses PBKDF2-HMAC-SHA256 key derivation + SHA256-CTR stream encryption +
HMAC-SHA256 authentication (Encrypt-then-MAC) using pure Python stdlib so the
standalone .exe stays tiny and has zero native crypto dependencies.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import ssl
import struct
import urllib.error
import urllib.parse
import urllib.request
import zlib
from typing import Any

DEFAULT_RELAY_URL = "https://ntfy.sh"
INLINE_SAFE_BYTES = 3800
_MAX_ATTACHMENT_BYTES = 512 * 1024
_PBKDF2_SALT = b"QuotaSync-E2E-v1-salt"
_PBKDF2_ITERS = 60_000
_ROOM_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"


def generate_room_code() -> str:
    """Generate a readable high-entropy Room Code like AGY-7K4P-9M2X-5Q8R."""
    parts = [
        "".join(secrets.choice(_ROOM_ALPHABET) for _ in range(4))
        for _ in range(3)
    ]
    return "AGY-" + "-".join(parts)


def normalize_room_code(code: str) -> str:
    return "".join(ch for ch in (code or "").upper().strip() if ch.isalnum() or ch == "-")


def derive_room_keys(room_code: str) -> tuple[str, bytes, bytes]:
    """Return (opaque_topic, enc_key_32B, mac_key_32B) from a shared Room Code."""
    norm = normalize_room_code(room_code)
    if len(norm) < 8:
        raise ValueError("Room code must be at least 8 characters.")
    topic_hash = hashlib.sha256(f"quotasync-topic-v1:{norm}".encode("utf-8")).hexdigest()[:28]
    topic = f"qsync_{topic_hash}"
    material = hashlib.pbkdf2_hmac("sha256", norm.encode("utf-8"), _PBKDF2_SALT, _PBKDF2_ITERS, dklen=64)
    return topic, material[:32], material[32:]


def _keystream(enc_key: bytes, nonce: bytes, length: int) -> bytes:
    out = bytearray()
    counter = 0
    while len(out) < length:
        block = hashlib.sha256(enc_key + nonce + struct.pack(">I", counter)).digest()
        out.extend(block)
        counter += 1
    return bytes(out[:length])


def encrypt_payload(obj: dict[str, Any], room_code: str) -> str:
    """Compress, encrypt, and authenticate a JSON-serializable dict -> base64 token."""
    _, enc_key, mac_key = derive_room_keys(room_code)
    raw = zlib.compress(json.dumps(obj, separators=(",", ":")).encode("utf-8"), level=9)
    nonce = os.urandom(16)
    ks = _keystream(enc_key, nonce, len(raw))
    ct = bytes(a ^ b for a, b in zip(raw, ks))
    tag = hmac.new(mac_key, b"v1" + nonce + ct, hashlib.sha256).digest()
    return base64.urlsafe_b64encode(b"v1" + nonce + tag + ct).decode("ascii")


def decrypt_payload(token: str, room_code: str) -> dict[str, Any]:
    """Verify HMAC, decrypt, and decompress a payload token."""
    _, enc_key, mac_key = derive_room_keys(room_code)
    blob = base64.urlsafe_b64decode(token.strip().encode("ascii"))
    if len(blob) < 2 + 16 + 32 + 1 or blob[:2] != b"v1":
        raise ValueError("Invalid ciphertext header.")
    nonce = blob[2:18]
    tag = blob[18:50]
    ct = blob[50:]
    expected = hmac.new(mac_key, b"v1" + nonce + ct, hashlib.sha256).digest()
    if not hmac.compare_digest(tag, expected):
        raise ValueError("Authentication failed (wrong room code or tampered data).")
    ks = _keystream(enc_key, nonce, len(ct))
    raw = bytes(a ^ b for a, b in zip(ct, ks))
    return json.loads(zlib.decompress(raw).decode("utf-8"))


def _ssl_context() -> ssl.SSLContext:
    try:
        import certifi
        return ssl.create_default_context(cafile=certifi.where())
    except Exception:
        return ssl.create_default_context()


class RoomSyncClient:
    """Publishes and polls encrypted usage state over HTTPS (default: ntfy.sh)."""

    def __init__(self, relay_url: str = DEFAULT_RELAY_URL):
        self.relay_url = (relay_url or DEFAULT_RELAY_URL).rstrip("/")
        self._ctx = _ssl_context()

    def push_state(self, room_code: str, payload: dict[str, Any], timeout: int = 10) -> dict[str, Any]:
        topic, _, _ = derive_room_keys(room_code)
        token = encrypt_payload(payload, room_code)
        url = f"{self.relay_url}/{topic}"
        req = urllib.request.Request(
            url,
            data=token.encode("ascii"),
            method="POST",
            headers={
                "Content-Type": "text/plain",
                "User-Agent": "QuotaSync/1.0",
            },
        )
        with urllib.request.urlopen(req, context=self._ctx, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            try:
                return json.loads(body)
            except Exception:
                return {"status": resp.status}

    def _is_same_relay_origin(self, url: str) -> bool:
        try:
            target = urllib.parse.urlparse(url)
            base = urllib.parse.urlparse(self.relay_url)
        except Exception:
            return False
        return (
            target.scheme.lower() in ("http", "https")
            and target.scheme.lower() == base.scheme.lower()
            and target.netloc.lower() == base.netloc.lower()
            and bool(target.netloc)
        )

    def pull_messages(
        self,
        room_code: str,
        since: str = "all",
        timeout: int = 12,
        seen_ids: set[str] | None = None,
    ) -> list[dict[str, Any]]:
        topic, _, _ = derive_room_keys(room_code)
        url = f"{self.relay_url}/{topic}/json?poll=1&since={since}"
        req = urllib.request.Request(url, headers={"User-Agent": "QuotaSync/1.0"})
        with urllib.request.urlopen(req, context=self._ctx, timeout=timeout) as resp:
            text = resp.read().decode("utf-8", errors="replace")

        out: list[dict[str, Any]] = []
        for line in text.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                env = json.loads(line)
            except Exception:
                continue
            if env.get("event") != "message":
                continue
            msg_id = str(env.get("id") or "")
            if seen_ids is not None and msg_id and msg_id in seen_ids:
                continue
            msg = str(env.get("message") or "").strip()
            dec: dict[str, Any] | None = None
            if msg:
                try:
                    dec = decrypt_payload(msg, room_code)
                except Exception:
                    dec = None
            if dec is None:
                att = env.get("attachment")
                att_url = att.get("url") if isinstance(att, dict) else None
                if isinstance(att_url, str) and att_url and self._is_same_relay_origin(att_url):
                    try:
                        att_req = urllib.request.Request(att_url, headers={"User-Agent": "QuotaSync/1.0"})
                        with urllib.request.urlopen(att_req, context=self._ctx, timeout=timeout) as att_resp:
                            att_text = att_resp.read(_MAX_ATTACHMENT_BYTES).decode("utf-8", errors="replace").strip()
                        if att_text:
                            dec = decrypt_payload(att_text, room_code)
                    except Exception:
                        dec = None
            if dec is None:
                continue
            dec["_relay_id"] = msg_id
            dec["_relay_time"] = env.get("time", 0)
            out.append(dec)
            if seen_ids is not None and msg_id:
                seen_ids.add(msg_id)
        return out
