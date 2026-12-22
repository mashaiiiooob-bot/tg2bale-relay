"""Telegram MTProto source (Telethon). Telethon is imported lazily so the rest of the
package works (and is testable) without it.

Strategy: poll each configured source for messages newer than a persisted cursor.
Cursor + jobs are written in one DB transaction, so a crash never skips a message.
"""

from __future__ import annotations

import asyncio
import logging
import time
from pathlib import Path
from typing import Any

from .config import Settings, TenantConfig, normalize_source
from .db import AsyncDB
from .errors import ConfigError, TransientError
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
        if self.client is not None:
            await self.client.disconnect()

    async def _entity(self, source: str) -> Any:
        if source not in self._entities:
            self._entities[source] = await self.client.get_entity(_entity_key(source))
        return self._entities[source]

    async def poll_once(self) -> int:
        """Poll the current enabled route snapshot; route edits are live."""
        total = 0
        routes = await self.db.active_routes()
        for route in routes:
            tenant = self._tenant_by_id.get(str(route["tenant_id"]))
            if tenant is None:
                logger.error("route %s references unknown tenant %s", route["route_id"], route["tenant_id"])
                continue
            source = str(route["source"])
            try:
                total += await self._poll_source(
                    tenant, source, route_id=str(route["route_id"]),
                    destination_chat_id=str(route["destination_chat_id"]),
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                wait = getattr(exc, "seconds", None)  # telethon FloodWaitError
                if isinstance(wait, int) and 0 < wait <= 300:
                    logger.warning("telegram flood wait %ss", wait)
                    await asyncio.sleep(wait)
                else:
                    logger.error("poll failed for %s/%s: %s: %s", tenant.id, source, type(exc).__name__, exc)
        return total

    async def validate_source(self, value: str) -> tuple[str, str]:
        """Resolve a source with the existing authenticated Telethon session."""
        source = normalize_source(value)
        entity = await self._entity(source)
        title = getattr(entity, "title", None) or getattr(entity, "username", None) or source
        return source, str(title)

    async def _poll_source(
        self, tenant: TenantConfig, source: str, *, route_id: str | None = None,
        destination_chat_id: str | None = None,
    ) -> int:
        entity = await self._entity(source)
        cursor = await self.db.get_cursor(tenant.id, source)
        if cursor is None:
            latest = await self.client.get_messages(entity, limit=1)
            top = latest[0].id if latest else 0
            cursor = max(0, top - self.settings.backfill_limit)
            await self.db.set_cursor(tenant.id, source, cursor)
            logger.info("initialised cursor for %s/%s at %d", tenant.id, source, cursor)
            if self.settings.backfill_limit == 0:
                return 0
        items: list[dict[str, Any]] = []
        newest = cursor
        max_age = self.settings.max_message_age_hours * 3600
        async for msg in self.client.iter_messages(entity, min_id=cursor, reverse=True, limit=200):
            newest = max(newest, msg.id)
            if max_age and msg.date is not None and time.time() - msg.date.timestamp() > max_age:
                continue
            classified = classify_message(msg)
            if classified is None:
                continue
            kind, payload = classified
            items.append({"source_message_id": msg.id, "kind": kind.value, "payload": payload})
        if newest == cursor and not items:
            return 0
        inserted = await self.db.enqueue_batch(
            tenant.id, source, items, newest, self.settings.max_attempts,
            route_id=route_id, destination_chat_id=destination_chat_id,
        )
        if inserted:
            logger.info("enqueued %d job(s) from %s/%s (cursor %d -> %d)", inserted, tenant.id, source, cursor, newest)
        return inserted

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
