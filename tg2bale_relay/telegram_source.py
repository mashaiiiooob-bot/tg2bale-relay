"""Telegram MTProto source (Telethon). Telethon is imported lazily so the rest of the
package works (and is testable) without it.

Strategy: poll each configured source for messages newer than a persisted cursor.
Cursor + jobs are written in one DB transaction, so a crash never skips a message.
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from typing import Any

from .config import Settings, TenantConfig, normalize_source
from .db import AsyncDB
from .errors import ConfigError, MediaTooLargeError, TransientError
from .ingest import Ingestor
from .logging_setup import register_secret
from .models import JobKind, MediaSpec
from .status import download_progress

logger = logging.getLogger(__name__)
_CHUNK = 512 * 1024  # largest MTProto GetFile request
_PARALLEL_MIN = 8 * 1024 * 1024
_CAP_MARKER = "MAX_DOWNLOAD_BYTES"


def _entity_key(source: str) -> int | str:
    return int(source) if source.lstrip("-").isdigit() else source


def _is_web_page_media(media: Any) -> bool:
    """Link previews carry MessageMediaWebPage and must not swallow the message text."""
    return "webpage" in type(media).__name__.lower()


def classify_message(msg: Any) -> tuple[JobKind, dict[str, Any]] | None:
    """Map a Telethon message to (kind, payload).

    - Text and web-preview text are relayed as TEXT.
    - Sticker/poll/service messages return None; Ingestor records them as auditable skips.
    - Unknown/non-downloadable media is recorded as UNSUPPORTED instead of dropped silently.
    """
    if getattr(msg, "action", None) is not None:
        return None
    text = (getattr(msg, "raw_text", None) or "").strip()
    f = getattr(msg, "file", None)
    media = getattr(msg, "media", None)
    grouped_id = getattr(msg, "grouped_id", None)
    if media is None or _is_web_page_media(media):
        return (JobKind.TEXT, {"text": text}) if text else None

    mime = (getattr(f, "mime_type", None) or "").lower() if f else ""
    name = getattr(f, "name", None) if f else None
    size = getattr(f, "size", None) if f else None
    duration = getattr(f, "duration", None) if f else None
    width = getattr(f, "width", None) if f else None
    height = getattr(f, "height", None) if f else None
    is_voice = getattr(msg, "voice", None) is not None
    is_video_note = getattr(msg, "video_note", None) is not None

    kind: JobKind | None = None
    if getattr(msg, "photo", None) is not None:
        kind = JobKind.PHOTO
        mime = mime or "image/jpeg"
    elif getattr(msg, "sticker", None) is not None or getattr(msg, "poll", None) is not None:
        return None
    elif getattr(msg, "video", None) is not None or is_video_note or mime.startswith("video/"):
        kind = JobKind.VIDEO
    elif is_voice or getattr(msg, "audio", None) is not None or mime.startswith("audio/"):
        kind = JobKind.AUDIO
    elif getattr(msg, "document", None) is not None or getattr(media, "document", None) is not None:
        kind = JobKind.DOCUMENT

    if kind is None:
        return JobKind.UNSUPPORTED, {
            "reason": f"unsupported_media:{type(media).__name__}",
            "text": text,
            "source_message_id": getattr(msg, "id", None),
        }

    spec = MediaSpec(
        kind=kind,
        caption=text,
        file_name=name,
        mime_type=mime or None,
        size=size,
        duration=duration,
        width=width,
        height=height,
        source_message_id=getattr(msg, "id", None),
        is_voice=is_voice,
        is_video_note=is_video_note,
    )
    payload: dict[str, Any] = {"media": spec.to_dict()}
    if grouped_id is not None:
        payload["grouped_id"] = str(grouped_id)
        payload["group_order"] = int(getattr(msg, "id", 0) or 0)
    return kind, payload


class TelegramSource:
    def __init__(self, settings: Settings, db: AsyncDB, tenants: list[TenantConfig]) -> None:
        self.settings, self.db, self.tenants = settings, db, tenants
        self._tenant_by_id = {tenant.id: tenant for tenant in tenants}
        self.client: Any = None
        self._entities: dict[str, Any] = {}
        self._ingestor: Ingestor | None = None
        self._dialogs_at = 0.0
        register_secret(settings.tg_session)
        register_secret(settings.tg_api_hash)

    async def _call(self, coro: Any, *, what: str) -> Any:
        """Bound every Telegram API call so one stalled source cannot wedge polling."""
        try:
            return await asyncio.wait_for(coro, timeout=self.settings.telegram_call_timeout)
        except asyncio.TimeoutError as exc:
            raise TransientError(
                f"telegram timeout during {what} after {self.settings.telegram_call_timeout:.0f}s"
            ) from exc

    async def start(self) -> None:
        self.settings.require_telegram()
        try:
            from telethon import TelegramClient
            from telethon.sessions import StringSession
        except ImportError as exc:
            raise ConfigError("Telethon is not installed: pip install -r requirements.txt") from exc
        self.client = TelegramClient(
            StringSession(self.settings.tg_session), self.settings.tg_api_id, self.settings.tg_api_hash,
            receive_updates=False,
            connection_retries=2,
            request_retries=2,
            retry_delay=1,
            flood_sleep_threshold=60,
        )
        await self._call(self.client.connect(), what="connect")
        if not await self._call(self.client.is_user_authorized(), what="auth check"):
            raise ConfigError("TG_SESSION is not authorized; regenerate it with 'generate-session'")

    async def stop(self) -> None:
        if self._ingestor is not None:
            await self._ingestor.close()
            self._ingestor = None
        if self.client is not None:
            try:
                await asyncio.wait_for(self.client.disconnect(), timeout=15)
            except Exception:
                pass

    async def _entity(self, source: str) -> Any:
        if source not in self._entities:
            key = _entity_key(source)
            try:
                entity = await self._call(self.client.get_entity(key), what=f"resolve {source}")
            except ValueError:
                # A StringSession has no entity cache: numeric IDs (private chats) need the dialog list.
                now = asyncio.get_running_loop().time()
                if not isinstance(key, int) or (self._dialogs_at and now - self._dialogs_at < 600):
                    raise
                await self._call(self.client.get_dialogs(), what="get_dialogs")
                self._dialogs_at = now
                entity = await self._call(self.client.get_entity(key), what=f"resolve {source}")
            self._entities[source] = entity
        return self._entities[source]

    async def poll_once(self) -> int:
        """Poll every enabled route independently; returns the number of jobs added."""
        if self._ingestor is None:
            self._ingestor = Ingestor(self, classify_message)
        return await self._ingestor.poll_once()

    async def validate_source(self, value: str) -> tuple[str, str]:
        """Resolve a source with the existing authenticated Telethon session."""
        source = normalize_source(value)
        entity = await self._entity(source)
        title = getattr(entity, "title", None) or getattr(entity, "username", None) or source
        return source, str(title)

    # ---- MediaFetcher protocol ----------------------------------------
    async def fetch_message(self, tenant: TenantConfig, source: str, message_id: int) -> Any | None:
        try:
            return await self._call(
                self.client.get_messages(await self._entity(source), ids=message_id),
                what=f"fetch {source}/{message_id}",
            )
        except TransientError:
            raise
        except Exception as exc:
            raise TransientError(f"cannot fetch message: {type(exc).__name__}: {exc}") from exc

    async def download(self, message: Any, target: Path) -> Path:
        partial = target.with_name(target.name + ".part")
        partial.unlink(missing_ok=True)
        max_bytes = self.settings.max_download_bytes
        report = download_progress.get()

        def _progress(current: int, total: int) -> None:
            if current > max_bytes:
                raise MediaTooLargeError(f"download exceeded {_CAP_MARKER} ({max_bytes})")
            if report:
                report(current, total)

        document = getattr(message, "document", None)
        size = getattr(document, "size", 0) or 0
        if size > max_bytes:
            raise MediaTooLargeError(f"source is {size} bytes, {_CAP_MARKER} is {max_bytes}")
        try:
            if self.settings.download_connections > 1 and size >= _PARALLEL_MIN:
                path = await self._call(
                    self._download_parallel(message, partial, size, report), what="parallel download"
                )
            else:
                path = await self._call(
                    self.client.download_media(message, file=str(partial), progress_callback=_progress),
                    what="download_media",
                )
        except MediaTooLargeError:
            partial.unlink(missing_ok=True)
            raise
        except TransientError:
            partial.unlink(missing_ok=True)
            raise
        except Exception as exc:
            partial.unlink(missing_ok=True)
            if _CAP_MARKER in str(exc):
                raise MediaTooLargeError(f"download exceeded {_CAP_MARKER} ({max_bytes})") from exc
            raise TransientError(f"download failed: {type(exc).__name__}: {exc}") from exc
        if not path:
            partial.unlink(missing_ok=True)
            raise TransientError("telegram returned no media")
        p = Path(path)
        try:
            actual = p.stat().st_size
        except OSError as exc:
            p.unlink(missing_ok=True)
            raise TransientError(f"downloaded file missing: {exc}") from exc
        if actual == 0:
            p.unlink(missing_ok=True)
            raise TransientError("download produced no data")
        if actual > max_bytes:
            p.unlink(missing_ok=True)
            raise MediaTooLargeError(f"downloaded file is {actual} bytes, exceeds {_CAP_MARKER} ({max_bytes})")
        p.replace(target)
        return target

    async def _download_parallel(self, message: Any, target: Path, size: int, report: Any) -> Path:
        """Keep several GetFile requests in flight, one per contiguous file segment, with a hard byte cap."""
        chunks = (size + _CHUNK - 1) // _CHUNK
        per_task = -(-chunks // self.settings.download_connections)
        max_bytes = self.settings.max_download_bytes
        received = 0

        with target.open("wb") as fh:
            async def fetch(first: int) -> None:
                nonlocal received
                position = first * _CHUNK
                async for chunk in self.client.iter_download(
                    message.media, offset=position, limit=min(per_task, chunks - first),
                    request_size=_CHUNK, file_size=size,
                ):
                    received += len(chunk)
                    if received > max_bytes:
                        raise MediaTooLargeError(f"download exceeded {_CAP_MARKER} ({max_bytes})")
                    # no await between seek and write, so tasks cannot interleave here
                    fh.seek(position)
                    fh.write(chunk)
                    position += len(chunk)
                    if report:
                        report(received, size)
                expected = min((first + per_task) * _CHUNK, size)
                if position != expected:
                    raise TransientError(f"incomplete download segment ({position} != {expected})")

            tasks = [asyncio.create_task(fetch(i)) for i in range(0, chunks, per_task)]
            try:
                await asyncio.gather(*tasks)
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        return target
