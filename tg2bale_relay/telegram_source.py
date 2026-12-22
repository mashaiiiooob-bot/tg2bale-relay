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
from .errors import ConfigError, TransientError
from .ingest import Ingestor
from .logging_setup import register_secret
from .models import JobKind, MediaSpec
from .status import download_progress

logger = logging.getLogger(__name__)
_CHUNK = 512 * 1024  # largest MTProto GetFile request
_PARALLEL_MIN = 8 * 1024 * 1024


def _entity_key(source: str) -> int | str:
    return int(source) if source.lstrip("-").isdigit() else source


def classify_message(msg: Any) -> tuple[JobKind, dict[str, Any]] | None:
    """Map a Telethon message to (kind, payload); None if unsupported (poll, sticker, service...)."""
    if getattr(msg, "action", None) is not None:
        return None
    text = (getattr(msg, "raw_text", None) or "").strip()
    f = getattr(msg, "file", None)
    media = getattr(msg, "media", None)
    if media is None:
        return (JobKind.TEXT, {"text": text}) if text else None
    mime = (getattr(f, "mime_type", None) or "").lower() if f else ""
    if getattr(msg, "photo", None) is not None:
        kind = JobKind.PHOTO
    elif getattr(msg, "sticker", None) is not None or getattr(msg, "poll", None) is not None:
        return None
    elif getattr(msg, "video", None) is not None or getattr(msg, "video_note", None) is not None or mime.startswith("video/"):
        kind = JobKind.VIDEO
    elif getattr(msg, "voice", None) is not None or getattr(msg, "audio", None) is not None or mime.startswith("audio/"):
        kind = JobKind.AUDIO
    elif getattr(msg, "document", None) is not None:
        kind = JobKind.DOCUMENT
    else:
        return None
    spec = MediaSpec(
        kind=kind,
        caption=text,
        file_name=getattr(f, "name", None) if f else None,
        mime_type=mime or ("image/jpeg" if kind == JobKind.PHOTO else None),
        size=getattr(f, "size", None) if f else None,
        duration=getattr(f, "duration", None) if f else None,
        width=getattr(f, "width", None) if f else None,
        height=getattr(f, "height", None) if f else None,
    )
    return kind, {"media": spec.to_dict()}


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
        )
        await self.client.connect()
        if not await self.client.is_user_authorized():
            raise ConfigError("TG_SESSION is not authorized; regenerate it with 'generate-session'")

    async def stop(self) -> None:
        if self._ingestor is not None:
            await self._ingestor.close()
        if self.client is not None:
            await self.client.disconnect()

    async def _entity(self, source: str) -> Any:
        if source not in self._entities:
            key = _entity_key(source)
            try:
                entity = await self.client.get_entity(key)
            except ValueError:
                # A StringSession has no entity cache: numeric IDs (private chats) need the dialog list.
                now = asyncio.get_running_loop().time()
                if not isinstance(key, int) or (self._dialogs_at and now - self._dialogs_at < 600):
                    raise
                await self.client.get_dialogs()
                self._dialogs_at = now
                entity = await self.client.get_entity(key)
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
            return await self.client.get_messages(await self._entity(source), ids=message_id)
        except Exception as exc:
            raise TransientError(f"cannot fetch message: {type(exc).__name__}: {exc}") from exc

    async def download(self, message: Any, target: Path) -> Path:
        partial = target.with_name(target.name + ".part")
        partial.unlink(missing_ok=True)
        document = getattr(message, "document", None)
        size = getattr(document, "size", 0) or 0
        if self.settings.download_connections > 1 and size >= _PARALLEL_MIN:
            path = await self._download_parallel(message, partial, size)
        else:
            path = await self.client.download_media(message, file=str(partial), progress_callback=download_progress.get())
        if not path:
            raise TransientError("telegram returned no media")
        Path(path).replace(target)
        return target

    async def _download_parallel(self, message: Any, target: Path, size: int) -> Path:
        """Keep several GetFile requests in flight, one per contiguous file segment."""
        chunks = (size + _CHUNK - 1) // _CHUNK
        per_task = -(-chunks // self.settings.download_connections)

        report, received = download_progress.get(), 0

        with target.open("wb") as fh:
            async def fetch(first: int) -> None:
                nonlocal received
                position = first * _CHUNK
                async for chunk in self.client.iter_download(
                    message.media, offset=position, limit=min(per_task, chunks - first),
                    request_size=_CHUNK, file_size=size,
                ):
                    # no await between seek and write, so tasks cannot interleave here
                    fh.seek(position)
                    fh.write(chunk)
                    position += len(chunk)
                    received += len(chunk)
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
