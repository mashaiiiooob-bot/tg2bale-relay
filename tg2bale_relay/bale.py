"""Bale Bot API client (Telegram-style Bot API at https://tapi.bale.ai).

Bale offers no idempotency key, so a request whose outcome is unknown (timeout,
connection reset, 5xx) is reported with maybe_delivered=True and may be duplicated
if it is retried.
"""

from __future__ import annotations

import asyncio
import mimetypes
import threading
from pathlib import Path
from typing import Any

import requests

from .config import BaleConfig
from .errors import MediaTooLargeError, PermanentError, TransientError
from .logging_setup import redact, register_secret
from .models import JobKind, MediaSpec

_METHODS = {
    JobKind.PHOTO: ("sendPhoto", "photo"),
    JobKind.VIDEO: ("sendVideo", "video"),
    JobKind.DOCUMENT: ("sendDocument", "document"),
    JobKind.AUDIO: ("sendAudio", "audio"),
}
_NOT_SENT = ("Failed to establish a new connection", "Name or service not known", "Temporary failure in name resolution")


def extract_message_id(result: dict[str, Any] | None) -> str | None:
    if not isinstance(result, dict):
        return None
    inner = result.get("result", result)
    if isinstance(inner, dict) and inner.get("message_id") is not None:
        return str(inner["message_id"])
    return None


def looks_like_caption_error(exc: Exception) -> bool:
    return "caption" in str(exc).lower()


class BaleClient:
    def __init__(self, config: BaleConfig) -> None:
        self.config = config
        register_secret(config.token)
        self._local = threading.local()

    def _session(self) -> requests.Session:
        """One keep-alive session per worker thread (skips a TLS handshake per request)."""
        session = getattr(self._local, "session", None)
        if session is None:
            session = self._local.session = requests.Session()
        return session

    def _url(self, method: str) -> str:
        return f"{self.config.base_url}/bot{self.config.token}/{method}"

    def _call(self, method: str, data: dict[str, Any], file_path: Path | None = None,
              field: str | None = None, mime: str | None = None) -> dict[str, Any]:
        timeout = (15, self.config.timeout_seconds)
        try:
            if file_path is not None and field:
                with file_path.open("rb") as fh:
                    resp = self._session().post(
                        self._url(method), data=data, timeout=timeout,
                        files={field: (file_path.name, fh, mime or "application/octet-stream")},
                    )
            else:
                resp = self._session().post(self._url(method), json=data, timeout=timeout)
        except requests.exceptions.ConnectTimeout as exc:
            raise TransientError(f"bale connect timeout: {redact(str(exc))[:200]}") from None
        except requests.exceptions.RequestException as exc:
            text = redact(str(exc))[:300]
            sent = not any(marker in text for marker in _NOT_SENT)
            raise TransientError(f"bale network error ({type(exc).__name__}): {text}", maybe_delivered=sent) from None

        try:
            body = resp.json()
        except ValueError:
            body = {}
        description = str(body.get("description") or resp.text[:200])
        if resp.status_code == 429:
            retry = (body.get("parameters") or {}).get("retry_after") or resp.headers.get("Retry-After")
            try:
                retry_after = float(retry) if retry is not None else None
            except (TypeError, ValueError):
                retry_after = None
            raise TransientError(f"bale rate limited: {description}", retry_after=retry_after)
        if resp.status_code >= 500:
            raise TransientError(f"bale server error {resp.status_code}: {description}", maybe_delivered=True)
        low = description.lower()
        if resp.status_code == 413 or "too large" in low or "too big" in low:
            raise MediaTooLargeError(f"bale rejected size: {description}")
        if resp.status_code in (401, 403) or "chat not found" in low:
            # fixable by the operator (token, admin rights, destination): keep retrying
            raise TransientError(f"bale access error {method} {resp.status_code}: {description}")
        if resp.status_code >= 400 or not body.get("ok", False):
            raise PermanentError(f"bale error {method} {resp.status_code}: {description}")
        return body

    async def send_message(self, chat_id: str, text: str,
                           reply_markup: dict[str, Any] | None = None) -> dict[str, Any]:
        data: dict[str, Any] = {"chat_id": chat_id, "text": text}
        if reply_markup is not None:
            data["reply_markup"] = reply_markup
        return await asyncio.to_thread(self._call, "sendMessage", data)

    async def edit_message(self, chat_id: str, message_id: str, text: str,
                           reply_markup: dict[str, Any] | None = None) -> dict[str, Any]:
        data: dict[str, Any] = {"chat_id": chat_id, "message_id": int(message_id), "text": text}
        if reply_markup is not None:
            data["reply_markup"] = reply_markup
        return await asyncio.to_thread(self._call, "editMessageText", data)

    async def get_updates(self, offset: int = 0, timeout: int = 20) -> list[dict[str, Any]]:
        body = await asyncio.to_thread(
            self._call, "getUpdates", {"offset": int(offset), "timeout": max(0, min(int(timeout), 50))}
        )
        result = body.get("result", [])
        return result if isinstance(result, list) else []

    async def answer_callback_query(self, callback_query_id: str, text: str | None = None,
                                    show_alert: bool = False) -> dict[str, Any]:
        data: dict[str, Any] = {"callback_query_id": callback_query_id, "show_alert": bool(show_alert)}
        if text:
            data["text"] = text[:180]
        return await asyncio.to_thread(self._call, "answerCallbackQuery", data)

    async def get_chat(self, chat_id: str) -> dict[str, Any]:
        return await asyncio.to_thread(self._call, "getChat", {"chat_id": chat_id})

    async def send_media(self, chat_id: str, path: Path, kind: JobKind, caption: str,
                         spec: MediaSpec | None = None) -> dict[str, Any]:
        method, field = _METHODS[kind]
        data: dict[str, Any] = {"chat_id": chat_id}
        if caption:
            data["caption"] = caption
        if kind == JobKind.VIDEO and spec is not None:
            for key in ("duration", "width", "height"):
                value = getattr(spec, key)
                if value:
                    data[key] = int(value)
            # Best-effort hint for Telegram video notes (Bale may ignore unknown fields).
            if getattr(spec, "is_video_note", False):
                data["supports_streaming"] = True
        if kind == JobKind.AUDIO and spec is not None:
            if spec.duration:
                data["duration"] = int(spec.duration)
            # Best-effort hint to preserve voice-message semantics.
            if getattr(spec, "is_voice", False):
                data["title"] = spec.file_name or "voice"
        mime = (spec.mime_type if spec and spec.mime_type else None) or mimetypes.guess_type(path.name)[0]
        return await asyncio.to_thread(self._call, method, data, path, field, mime)

    async def get_me(self) -> dict[str, Any]:
        return await asyncio.to_thread(self._call, "getMe", {})
