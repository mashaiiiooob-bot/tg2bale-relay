"""Delivery engine: text, single media, albums, unsupported notices and split delivery with crash recovery."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import os
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from .bale import BaleClient, extract_message_id, looks_like_caption_error
from .config import Settings, TenantConfig
from .db import AsyncDB
from .errors import MediaTooLargeError, PermanentError, RelayError, TransientError, VideoProcessingError
from .journal import DeliveryJournal, UploadJournal
from .models import Job, JobKind, MediaSpec
from .status import StatusReporter, download_progress, ffmpeg_progress
from .video_split import (
    build_part_caption,
    check_disk_space,
    extract_title,
    probe_video,
    remux_to_mp4,
    sha256_file,
    split_adaptive,
    split_once,
)

logger = logging.getLogger(__name__)
CAPTION_LIMIT = 1024
TEXT_LIMIT = 4096
MiB = 1024 * 1024


@dataclass
class TenantRuntime:
    config: TenantConfig
    bale: BaleClient


class MediaFetcher(Protocol):
    async def fetch_message(self, tenant: TenantConfig, source: str, message_id: int) -> Any | None: ...
    async def download(self, message: Any, target: Path) -> Path: ...


def safe_filename(name: str | None, fallback: str) -> str:
    base = Path(name or "").name
    base = re.sub(r"[^\w.\- ()\[\]]+", "_", base, flags=re.UNICODE).strip(" .")
    return base[:120] or fallback


def split_text(text: str, limit: int = TEXT_LIMIT) -> list[str]:
    text = text.strip()
    if len(text) <= limit:
        return [text] if text else []
    chunks: list[str] = []
    while len(text) > limit:
        cut = max(text.rfind("\n", 0, limit), text.rfind(" ", 0, limit))
        if cut < limit // 2:
            cut = limit
        chunks.append(text[:cut].rstrip())
        text = text[cut:].lstrip()
    if text:
        chunks.append(text)
    return chunks


def _fingerprint(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class DeliveryEngine:
    def __init__(
        self,
        settings: Settings,
        db: AsyncDB,
        runtimes: dict[str, TenantRuntime],
        fetcher: MediaFetcher,
        journal: UploadJournal | None = None,
        delivery_journal: DeliveryJournal | None = None,
    ) -> None:
        self.settings = settings
        self.db = db
        self.runtimes = runtimes
        self.fetcher = fetcher
        self.status = StatusReporter(settings.status_chat_id, settings.status_interval)
        self.journal = journal or UploadJournal(settings.journal_dir)
        self.delivery_journal = delivery_journal or DeliveryJournal(settings.journal_dir / "delivery")
        self._ffmpeg_slots = asyncio.Semaphore(settings.video_split_max_concurrent)

    # ------------------------------------------------------------ paths
    @staticmethod
    def destination(job: Job, rt: TenantRuntime) -> str:
        return job.destination_chat_id or rt.config.bale.chat_id

    def job_dir(self, job: Job) -> Path:
        return self.settings.temp_dir / job.tenant_id / f"job_{job.id}"

    async def discard(self, job: Job) -> None:
        await asyncio.to_thread(shutil.rmtree, self.job_dir(job), True)

    # ------------------------------------------------------------ audit / journal helpers
    async def _audit(self, job: Job, code: str, detail: str, level: str = "warning") -> None:
        try:
            await self.db.add_audit(
                level=level, code=code, detail=detail,
                tenant_id=job.tenant_id, source=job.source,
                source_message_id=job.source_message_id, job_id=job.id,
            )
        except Exception:
            logger.exception("could not record audit event", extra={"job_id": job.id, "code": code})

    def _dj_identity(self, job: Job, destination: str, phase: str, index: int, fingerprint: str) -> dict[str, Any]:
        return {
            "tenant_id": job.tenant_id, "job_id": job.id, "phase": phase, "index": index,
            "destination": destination, "fingerprint": fingerprint,
        }

    def _read_dj(self, job: Job, destination: str, phase: str, index: int, fingerprint: str) -> dict[str, Any] | None:
        return self.delivery_journal.read_validated(
            **self._dj_identity(job, destination, phase, index, fingerprint)
        )

    def _write_dj(self, job: Job, destination: str, phase: str, index: int, fingerprint: str,
                  state: str, bale_message_id: str | None = None) -> None:
        self.delivery_journal.write(
            state=state, bale_message_id=bale_message_id,
            **self._dj_identity(job, destination, phase, index, fingerprint),
        )

    async def _reload_payload(self, job_id: int) -> dict[str, Any]:
        row = await self.db.job_row(job_id)
        if row is None:
            return {}
        return json.loads(row["payload"] or "{}")

    async def _send_or_journal(
        self, job: Job, rt: TenantRuntime, *, phase: str, index: int, destination: str,
        fingerprint: str, send: Any, label: str,
    ) -> Any:
        """Write 'sending' before Bale, 'sent' after, and honour AMBIGUOUS_POLICY on unknown outcomes."""
        rec = self._read_dj(job, destination, phase, index, fingerprint)
        if rec and rec["state"] == "sent":
            logger.info("%s %s recovered from delivery journal", label, index, extra={"job_id": job.id})
            return {"message_id": rec.get("bale_message_id")}
        if rec and rec["state"] == "sending" and self.settings.ambiguous_policy == "skip":
            detail = f"{label} {index} outcome unknown; AMBIGUOUS_POLICY=skip, assuming delivered"
            logger.warning("%s", detail, extra={"job_id": job.id})
            await self._audit(job, "ambiguous_assumed_delivered", detail)
            return {"message_id": rec.get("bale_message_id")}
        if rec and rec["state"] == "sending":
            detail = f"{label} {index} outcome unknown; resending (possible duplicate)"
            logger.warning("%s", detail, extra={"job_id": job.id})
            await self._audit(job, "ambiguous_resend", detail)
        self._write_dj(job, destination, phase, index, fingerprint, "sending")
        try:
            result = await send()
        except TransientError as exc:
            if not exc.maybe_delivered:
                self._write_dj(job, destination, phase, index, fingerprint, "failed")
                raise
            detail = f"{label} {index} ambiguous failure: {exc}"
            await self._audit(job, "ambiguous_send", detail)
            if self.settings.ambiguous_policy == "skip":
                self._write_dj(job, destination, phase, index, fingerprint, "sent")
                await self._audit(job, "ambiguous_assumed_delivered", detail)
                return {"message_id": None}
            raise
        except PermanentError as exc:
            self._write_dj(job, destination, phase, index, fingerprint, "failed")
            raise
        except Exception as exc:
            self._write_dj(job, destination, phase, index, fingerprint, "failed")
            raise
        self._write_dj(job, destination, phase, index, fingerprint, "sent", extract_message_id(result))
        return result

    # ------------------------------------------------------------ entry
    async def process(self, job: Job) -> None:
        rt = self.runtimes.get(job.tenant_id)
        if rt is None:
            raise PermanentError(f"unknown tenant {job.tenant_id!r}")
        if job.kind == JobKind.TEXT:
            await self._deliver_text(job, rt)
            return
        if job.kind == JobKind.UNSUPPORTED:
            await self._deliver_unsupported(job, rt)
            return
        if job.kind == JobKind.ALBUM:
            await self._deliver_album(job, rt)
            return
        if "media" not in job.payload:
            raise PermanentError("media job without media spec")
        spec = MediaSpec.from_dict(job.payload["media"])
        split = await self.db.get_split_by_job(job.id)
        if split is not None:
            await self._resume_split(job, rt, spec, split)
        else:
            path = await self._ensure_source(job, rt, spec)
            # Normalise non-MP4 video before deciding split vs single (finding 10/16).
            path, spec = await self._prepare_video(job, spec, path)
            if self._should_split(spec, path.stat().st_size, rt):
                await self._split_and_deliver(job, rt, spec, path)
            else:
                await self._deliver_single(job, rt, spec, path)
        if self.settings.video_split_cleanup or split is None:
            await self.discard(job)

    # ------------------------------------------------------------- text
    async def _deliver_text(self, job: Job, rt: TenantRuntime) -> None:
        chunks = split_text(str(job.payload.get("text", "")))
        if not chunks:
            await self._audit(job, "empty_text_skipped", "empty text message skipped")
            logger.warning("empty text message skipped", extra={"job_id": job.id})
            return
        dest = self.destination(job, rt)
        payload = await self._reload_payload(job.id)
        done = int(payload.get("chunks_done", 0))
        # Recover chunks whose journal says 'sent' but whose DB update was lost in a crash.
        for index in range(done, len(chunks)):
            fp = _fingerprint(chunks[index])
            rec = self._read_dj(job, dest, "text", index, fp)
            if rec and rec["state"] == "sent":
                done = index + 1
                await self.db.update_payload(job.id, {"chunks_done": done, f"chunk_{index}_msgid": rec.get("bale_message_id")})
            else:
                break
        for index in range(done, len(chunks)):
            chunk = chunks[index]
            fp = _fingerprint(chunk)
            result = await self._send_or_journal(
                job, rt, phase="text", index=index, destination=dest, fingerprint=fp,
                send=lambda c=chunk: rt.bale.send_message(dest, c), label="text chunk",
            )
            await self.db.update_payload(
                job.id, {"chunks_done": index + 1, f"chunk_{index}_msgid": extract_message_id(result)}
            )

    async def _deliver_unsupported(self, job: Job, rt: TenantRuntime) -> None:
        reason = str(job.payload.get("reason") or "unsupported")
        text = str(job.payload.get("text") or "").strip()
        dest = self.destination(job, rt)
        detail = f"unsupported message recorded: reason={reason} source_message_id={job.source_message_id}"
        await self._audit(job, "unsupported_message", detail)
        logger.warning("%s", detail, extra={"job_id": job.id})
        if rt.config.send_unsupported_notice and not job.payload.get("notice_sent"):
            notice = f"⚠️ Unsupported Telegram message was not relayed ({reason})."
            if text:
                notice += f"\n\n{text[:500]}"
            fp = _fingerprint(notice)
            try:
                await self._send_or_journal(
                    job, rt, phase="unsupported_notice", index=0, destination=dest, fingerprint=fp,
                    send=lambda: rt.bale.send_message(dest, notice), label="unsupported notice",
                )
                await self.db.update_payload(job.id, {"notice_sent": True})
            except RelayError as exc:
                raise TransientError(f"failed to send unsupported-message notice: {exc}") from exc

    # ------------------------------------------------------------ source
    async def _ensure_source(
        self, job: Job, rt: TenantRuntime, spec: MediaSpec, *,
        message_id: int | None = None, subdir: str | None = None,
    ) -> Path:
        msg_id = int(message_id if message_id is not None else (spec.source_message_id or job.source_message_id))
        src_dir = self.job_dir(job) / (subdir or "source")
        src_dir.mkdir(parents=True, exist_ok=True)
        target = src_dir / safe_filename(spec.file_name, f"media_{msg_id}.bin")
        if target.is_file() and target.stat().st_size > 0:
            cached = target.stat().st_size
            if (spec.size is None or cached == spec.size) and cached <= self.settings.max_download_bytes:
                return target
            target.unlink(missing_ok=True)
        if spec.size and spec.size > self.settings.max_download_bytes:
            raise MediaTooLargeError(
                f"source is {spec.size} bytes, MAX_DOWNLOAD_BYTES is {self.settings.max_download_bytes}"
            )
        message = await self.fetcher.fetch_message(rt.config, job.source, msg_id)
        if message is None:
            detail = f"source message no longer available (source={job.source} id={msg_id})"
            await self._audit(job, "source_unavailable", detail, level="error")
            raise PermanentError(detail)
        try:
            check_disk_space(self.settings.temp_dir, int((spec.size or 0) * 2.5) + 64 * MiB)
        except VideoProcessingError as exc:
            raise TransientError(str(exc)) from exc
        self.status.stage(job.id, "⬇️ دانلود از تلگرام")
        token = download_progress.set(lambda done, total: self.status.progress(job.id, done, total))
        try:
            path = await self.fetcher.download(message, target)
        except RelayError:
            raise
        except Exception as exc:  # telethon errors etc.
            raise TransientError(f"download failed: {type(exc).__name__}: {exc}") from exc
        finally:
            download_progress.reset(token)
        if path is None or not path.is_file() or path.stat().st_size == 0:
            raise TransientError("download produced no data")
        size = path.stat().st_size
        if size > self.settings.max_download_bytes:
            path.unlink(missing_ok=True)
            raise MediaTooLargeError(
                f"downloaded file is {size} bytes, exceeds MAX_DOWNLOAD_BYTES ({self.settings.max_download_bytes})"
            )
        return path

    # ------------------------------------------------------------ prepare video
    async def _prepare_video(
        self, job: Job, spec: MediaSpec, path: Path, *, subdir: str = "prepared"
    ) -> tuple[Path, MediaSpec]:
        """Remux/transcode non-MP4 video so Bale receives an MP4 and large videos can be split."""
        if spec.kind != JobKind.VIDEO or (spec.mime_type or "").lower() == "video/mp4":
            return path, spec
        async with self._ffmpeg_slots:
            out = await remux_to_mp4(path, self.job_dir(job) / subdir)
        new_spec = MediaSpec.from_dict({
            **spec.to_dict(), "mime_type": "video/mp4", "file_name": out.name, "size": out.stat().st_size,
        })
        return out, new_spec

    async def _prepare_video_for_split(self, job: Job, spec: MediaSpec, path: Path) -> tuple[Path, MediaSpec]:
        return await self._prepare_video(job, spec, path)

    # ------------------------------------------------------------ single
    def _should_split(self, spec: MediaSpec, size: int, rt: TenantRuntime) -> bool:
        if not self.settings.video_split_enabled or spec.kind != JobKind.VIDEO:
            return False
        is_mp4 = (spec.mime_type or "").lower() == "video/mp4"
        limit = rt.config.bale.video_max_bytes if is_mp4 else rt.config.bale.file_max_bytes
        return size > limit

    def _content_dedup_enabled(self) -> bool:
        return os.environ.get("CONTENT_DEDUP", "true").strip().lower() == "true"

    async def _deliver_single(
        self, job: Job, rt: TenantRuntime, spec: MediaSpec, path: Path, *,
        payload_prefix: str = "", subdir: str | None = None,
    ) -> None:
        cfg = rt.config.bale
        dest = self.destination(job, rt)
        size = path.stat().st_size
        kind = spec.kind
        if kind == JobKind.VIDEO and (spec.mime_type or "").lower() != "video/mp4":
            path, spec = await self._prepare_video(
                job, spec, path, subdir=f"{payload_prefix}prepared" if payload_prefix else "prepared"
            )
            size = path.stat().st_size
        if kind == JobKind.PHOTO and size > cfg.photo_max_bytes:
            kind = JobKind.DOCUMENT
        limit = {JobKind.PHOTO: cfg.photo_max_bytes, JobKind.VIDEO: cfg.video_max_bytes}.get(kind, cfg.file_max_bytes)
        if size > limit:
            notice_key = f"{payload_prefix}oversize_notice_sent"
            if rt.config.send_unsupported_notice and not job.payload.get(notice_key):
                try:
                    await rt.bale.send_message(
                        dest,
                        f"⚠️ {spec.file_name or 'file'} is too large to relay ({size} bytes, limit {limit})",
                    )
                    await self.db.update_payload(job.id, {notice_key: True})
                except RelayError:
                    pass
            raise MediaTooLargeError(f"{kind.value} is {size} bytes, tenant limit {limit}")

        payload = await self._reload_payload(job.id)
        key_sent = f"{payload_prefix}media_sent"
        key_msg = f"{payload_prefix}media_message_id"
        key_inline = f"{payload_prefix}inline_caption_used"
        key_hash = f"{payload_prefix}media_sha256"
        key_caption_done = f"{payload_prefix}caption_chunks_done"
        digest = str(payload.get(key_hash) or "")
        if not digest:
            digest = await asyncio.to_thread(sha256_file, path)
            await self.db.update_payload(job.id, {key_hash: digest})
            payload[key_hash] = digest

        caption = spec.caption.strip()
        inline_caption = caption if len(caption) <= CAPTION_LIMIT else ""
        sent = bool(payload.get(key_sent))
        dj_phase = f"{payload_prefix}single" if payload_prefix else "single"
        dj_rec = self._read_dj(job, dest, dj_phase, 0, digest)
        if dj_rec and dj_rec["state"] == "sent":
            sent = True
            if not payload.get(key_msg) and dj_rec.get("bale_message_id"):
                await self.db.update_payload(job.id, {key_msg: dj_rec["bale_message_id"]})
        if not sent:
            dedup_key = dest if self._content_dedup_enabled() else f"{dest}|{job.source}|{job.source_message_id}"
            window = self.settings.content_dedup_window_seconds if self._content_dedup_enabled() else None
            if await self.db.get_media_hash(job.tenant_id, dedup_key, digest, within_seconds=window) is not None:
                detail = f"duplicate content suppressed for {job.source}/{job.source_message_id}"
                logger.info("duplicate content, skipping send", extra={"job_id": job.id})
                await self._audit(job, "duplicate_content_skipped", detail, level="info")
                self.status.stage(job.id, "♻️ فایل تکراری")
                await self.db.update_payload(job.id, {"duplicate": True})
                return

            self.status.stage(job.id, f"⬆️ در حال آپلود به بله ({size / MiB:.1f} مگابایت)")

            async def _send(inline: str) -> Any:
                return await rt.bale.send_media(dest, path, kind, inline, spec)

            try:
                result = await self._send_or_journal(
                    job, rt, phase=dj_phase, index=0, destination=dest, fingerprint=digest,
                    send=lambda: _send(inline_caption), label="single media",
                )
            except PermanentError as exc:
                if inline_caption and not isinstance(exc, MediaTooLargeError) and looks_like_caption_error(exc):
                    result = await self._send_or_journal(
                        job, rt, phase=dj_phase, index=0, destination=dest, fingerprint=digest,
                        send=lambda: _send(""), label="single media (caption fallback)",
                    )
                    inline_caption = ""
                else:
                    raise
            await self.db.update_payload(
                job.id,
                {
                    key_sent: True,
                    key_msg: extract_message_id(result),
                    key_inline: bool(inline_caption),
                    key_hash: digest,
                },
            )
            payload[key_sent] = True
            payload[key_inline] = bool(inline_caption)
        else:
            # Resuming after a crash: keep the same inline-caption decision.
            inline_caption = inline_caption if bool(payload.get(key_inline, bool(inline_caption))) else ""

        used_inline = bool(payload.get(key_inline, bool(inline_caption)))
        if caption and not used_inline:
            for index, chunk in enumerate(split_text(caption)):
                if index >= int(payload.get(key_caption_done, 0)):
                    fp = _fingerprint(chunk)
                    await self._send_or_journal(
                        job, rt, phase=f"{payload_prefix}caption", index=index,
                        destination=dest, fingerprint=fp,
                        send=lambda c=chunk: rt.bale.send_message(dest, c), label="caption chunk",
                    )
                    await self.db.update_payload(job.id, {key_caption_done: index + 1})
        # Record the content hash only AFTER media + caption are fully delivered.
        dedup_key = dest if self._content_dedup_enabled() else f"{dest}|{job.source}|{job.source_message_id}"
        bale_mid = str(payload.get(key_msg) or "") or None
        await self.db.store_media_hash(job.tenant_id, dedup_key, digest, bale_mid)

    # ------------------------------------------------------------- split
    def _effective_target(self, rt: TenantRuntime) -> int:
        s, limit = self.settings, rt.config.bale.video_max_bytes
        scaled = int(s.video_split_target_bytes * limit / s.bale_video_max_bytes)
        target = min(scaled, int(limit * 0.94), 45_000_000)
        if target < s.video_min_part_bytes:
            raise PermanentError(
                f"effective split target {target} < VIDEO_MIN_PART_BYTES {s.video_min_part_bytes} "
                f"(tenant video limit {limit})"
            )
        return target

    async def _split_and_deliver(self, job: Job, rt: TenantRuntime, spec: MediaSpec, path: Path) -> None:
        s = self.settings
        path, spec = await self._prepare_video_for_split(job, spec, path)
        size = path.stat().st_size
        target = self._effective_target(rt)
        try:
            check_disk_space(s.temp_dir, int(size * 1.3) + 32 * MiB)
            info = await probe_video(path)
        except VideoProcessingError as exc:
            raise PermanentError(f"cannot prepare video: {exc}") from exc
        if not info.duration_seconds or not info.has_video:
            raise PermanentError("source has no usable video stream or duration; refusing to split")
        base_parts = max(2, math.ceil(size / target))
        if base_parts > s.video_split_max_parts:
            raise MediaTooLargeError(
                f"video needs {base_parts} parts (max {s.video_split_max_parts}); raise VIDEO_SPLIT_MAX_PARTS or pre-split"
            )
        split_dir = self.job_dir(job) / "split"
        self.status.stage(job.id, "✂️ تقسیم ویدیو")
        logger.info(
            "splitting video size=%d target=%d base_parts=%d duration=%.1fs mode=%s",
            size, target, base_parts, info.duration_seconds, s.video_split_mode, extra={"job_id": job.id},
        )
        async with self._ffmpeg_slots:
            progress_token = ffmpeg_progress.set(
                lambda done: self.status.progress(job.id, done, info.duration_seconds or 1.0)
            )
            try:
                result = await split_adaptive(
                    input_path=path, output_dir=split_dir, info=info, base_parts=base_parts,
                    target_bytes=target, mode=s.video_split_mode, total_timeout=s.video_split_timeout,
                    max_attempts=s.video_split_max_attempts, max_parts=s.video_split_max_parts,
                    preset=s.video_split_preset, verify_decode=s.video_verify_decode,
                )
            except VideoProcessingError as exc:
                await asyncio.to_thread(shutil.rmtree, split_dir, True)
                raise PermanentError(f"video split failed: {exc}") from exc
            except BaseException:
                await asyncio.to_thread(shutil.rmtree, split_dir, True)
                raise
            finally:
                ffmpeg_progress.reset(progress_token)
        parts_meta = []
        for part, pinfo in zip(result.parts, result.infos):
            parts_meta.append({
                "filename": part.name,
                "size_bytes": part.stat().st_size,
                "sha256": await asyncio.to_thread(sha256_file, part),
                "duration_seconds": pinfo.duration_seconds,
            })
        split_id = await self.db.create_split(
            job_id=job.id, tenant_id=job.tenant_id, destination_chat_id=self.destination(job, rt),
            title=extract_title(spec.caption, spec.file_name, info), original_caption=spec.caption,
            split_mode=result.mode_used, split_dir=str(split_dir), parts=parts_meta,
        )
        logger.info("split persisted split_id=%s parts=%d mode=%s", split_id, len(parts_meta), result.mode_used, extra={"job_id": job.id})
        await self._upload_parts(job, rt, spec, split_id)

    async def _resume_split(self, job: Job, rt: TenantRuntime, spec: MediaSpec, split: Any) -> None:
        parts = await self.db.get_parts(split["id"])
        split_dir = Path(split["split_dir"])
        missing = [p for p in parts if p["status"] != "done" and not (split_dir / p["filename"]).is_file()]
        if not missing:
            await self._upload_parts(job, rt, spec, split["id"])
            return
        logger.warning("split files missing for job %s; rebuilding with stored plan", job.id)
        delivered = [p for p in parts if p["status"] == "done"]
        path = await self._ensure_source(job, rt, spec)
        path, spec = await self._prepare_video_for_split(job, spec, path)
        try:
            info = await probe_video(path)
            async with self._ffmpeg_slots:
                new_parts = await split_once(
                    input_path=path, output_dir=split_dir, mode=split["split_mode"],
                    num_parts=split["total_parts"], duration=info.duration_seconds or 0,
                    target_bytes=self._effective_target(rt), timeout=self.settings.video_split_timeout,
                    preset=self.settings.video_split_preset, height=info.height,
                )
        except VideoProcessingError as exc:
            logger.warning("deterministic rebuild failed: %s", exc)
            new_parts = []
        identical = len(new_parts) == len(parts) and all(
            n.name == p["filename"] and n.stat().st_size == p["size_bytes"] and sha256_file(n) == p["sha256"]
            for n, p in zip(new_parts, parts)
        )
        if identical:
            await self._upload_parts(job, rt, spec, split["id"])
            return
        if delivered:
            logger.warning(
                "split is not reproducible; restarting job %s from scratch. %d part(s) already delivered "
                "WILL BE DUPLICATED", job.id, len(delivered),
            )
            await self._audit(
                job, "split_not_reproducible",
                f"{len(delivered)} part(s) already delivered; non-reproducible rebuild, duplicates possible",
            )
        await self.db.delete_split(split["id"])
        self.journal.clear_job(job.tenant_id, job.id)
        await self._split_and_deliver(job, rt, spec, path)

    async def _upload_parts(self, job: Job, rt: TenantRuntime, spec: MediaSpec, split_id: int) -> None:
        split = await self.db.get_split(split_id)
        if split is None:
            raise PermanentError(f"split {split_id} disappeared")
        total = int(split["total_parts"])
        split_dir = Path(split["split_dir"])
        chat_id = str(split["destination_chat_id"])
        for part in await self.db.get_parts(split_id):
            if part["status"] == "done":
                continue
            ident = {
                "tenant_id": job.tenant_id, "job_id": job.id, "split_uid": split["split_uid"],
                "part_index": part["part_index"], "filename": part["filename"],
                "size_bytes": part["size_bytes"], "sha256": part["sha256"],
            }
            record = self.journal.read_validated(**ident)
            if record and record["state"] == "sent":
                logger.warning("part %d recovered from journal (DB was behind)", part["part_index"] + 1, extra={"job_id": job.id})
                await self.db.mark_part_done(part["id"], record.get("bale_message_id"), "recovered from journal")
                continue
            ambiguous = part["status"] == "sending" or (record is not None and record["state"] == "sending")
            if ambiguous and self.settings.ambiguous_policy == "skip":
                logger.warning("part %d outcome unknown; AMBIGUOUS_POLICY=skip, assuming delivered", part["part_index"] + 1)
                await self._audit(job, "ambiguous_part_assumed", f"part {part['part_index'] + 1} assumed delivered (skip policy)")
                await self.db.mark_part_done(part["id"], None, "assumed delivered (ambiguous, skip policy)")
                continue
            if ambiguous:
                logger.warning("part %d outcome unknown; resending (possible duplicate)", part["part_index"] + 1, extra={"job_id": job.id})
                await self._audit(job, "ambiguous_part_resend", f"part {part['part_index'] + 1} resent (ambiguous, resend policy)")

            part_path = split_dir / part["filename"]
            if not part_path.is_file():
                raise TransientError(f"part file missing: {part['filename']}")
            if part_path.stat().st_size != part["size_bytes"] or await asyncio.to_thread(sha256_file, part_path) != part["sha256"]:
                raise PermanentError(f"part {part['filename']} does not match its recorded fingerprint")
            if part["size_bytes"] > rt.config.bale.video_max_bytes:
                raise MediaTooLargeError(f"part {part['part_index'] + 1} exceeds tenant video limit")

            caption = build_part_caption(
                part_index=part["part_index"], total_parts=total, title=split["title"] or "",
                original_caption=split["original_caption"] or "", label_template=self.settings.part_label,
            )
            part_spec = MediaSpec(
                kind=JobKind.VIDEO, caption=caption, file_name=part["filename"], mime_type="video/mp4",
                size=part["size_bytes"], duration=part["duration_seconds"], width=spec.width, height=spec.height,
            )
            self.status.stage(job.id, f"⬆️ آپلود پارت {part['part_index'] + 1} از {total} به بله")
            self.journal.write(state="sending", **ident)
            await self.db.mark_part_sending(part["id"])
            try:
                result = await rt.bale.send_media(chat_id, part_path, JobKind.VIDEO, caption, part_spec)
            except TransientError as exc:
                await self._part_failed(part, ident, exc, ambiguous=exc.maybe_delivered)
                raise
            except PermanentError as exc:
                await self._part_failed(part, ident, exc, ambiguous=False)
                raise
            message_id = extract_message_id(result)
            self.journal.write(state="sent", bale_message_id=message_id, **ident)
            try:
                await self.db.mark_part_done(part["id"], message_id)
            except Exception:
                logger.critical("part %d delivered but DB write failed; journal will recover it", part["part_index"] + 1, exc_info=True)
                raise
            logger.info("uploaded part %d/%d", part["part_index"] + 1, total, extra={"job_id": job.id})

        await self.db.complete_split(split_id)
        if self.settings.video_split_cleanup:
            await asyncio.to_thread(shutil.rmtree, split_dir, True)
            self.journal.clear_job(job.tenant_id, job.id)

    async def _part_failed(self, part: Any, ident: dict[str, Any], exc: Exception, *, ambiguous: bool) -> None:
        if not ambiguous:
            self.journal.write(state="failed", **ident)
        await self.db.mark_part_failed(part["id"], str(exc), ambiguous=ambiguous)

    # ------------------------------------------------------------- album
    async def _deliver_album(self, job: Job, rt: TenantRuntime) -> None:
        items = list(job.payload.get("items") or [])
        if not items:
            await self._audit(job, "empty_album", "album had no items")
            await self.discard(job)
            return
        done = int(job.payload.get("album_done", 0))
        for idx in range(done, len(items)):
            spec = MediaSpec.from_dict(items[idx])
            msg_id = spec.source_message_id or job.source_message_id
            sub_job = Job(
                id=job.id, tenant_id=job.tenant_id, source=job.source, source_message_id=msg_id,
                kind=spec.kind, payload={"media": spec.to_dict(), "album_parent": job.id, "album_index": idx},
            )
            path = await self._ensure_source(sub_job, rt, spec, message_id=msg_id, subdir=f"album_{idx}")
            await self._deliver_single_album_item(job, rt, spec, path, idx)
            await self.db.update_payload(job.id, {"album_done": idx + 1})
        await self.discard(job)

    async def _deliver_single_album_item(
        self, parent: Job, rt: TenantRuntime, spec: MediaSpec, path: Path, idx: int
    ) -> None:
        prefix = f"album_{idx}_"
        cfg = rt.config.bale
        dest = self.destination(parent, rt)
        size = path.stat().st_size
        kind = spec.kind
        if kind == JobKind.VIDEO and (spec.mime_type or "").lower() != "video/mp4":
            path, spec = await self._prepare_video(parent, spec, path, subdir=f"{prefix}prepared")
            size = path.stat().st_size
        if kind == JobKind.PHOTO and size > cfg.photo_max_bytes:
            kind = JobKind.DOCUMENT
        limit = {JobKind.PHOTO: cfg.photo_max_bytes, JobKind.VIDEO: cfg.video_max_bytes}.get(kind, cfg.file_max_bytes)
        if size > limit:
            if kind == JobKind.VIDEO and self.settings.video_split_enabled and (spec.mime_type or "").lower() == "video/mp4":
                await self._split_and_deliver_album_item(parent, rt, spec, path, idx)
                return
            if rt.config.send_unsupported_notice and not parent.payload.get(f"{prefix}oversize_notice_sent"):
                try:
                    await rt.bale.send_message(
                        dest,
                        f"⚠️ Album item too large to relay ({spec.file_name or 'file'}, {size} bytes, limit {limit})",
                    )
                    await self.db.update_payload(parent.id, {f"{prefix}oversize_notice_sent": True})
                except RelayError:
                    pass
            raise MediaTooLargeError(f"album item {idx} {kind.value} is {size} bytes, tenant limit {limit}")

        await self._deliver_single(parent, rt, spec, path, payload_prefix=prefix, subdir=f"album_{idx}")

    async def _split_and_deliver_album_item(
        self, parent: Job, rt: TenantRuntime, spec: MediaSpec, path: Path, idx: int
    ) -> None:
        """Split oversized MP4 album video item; state lives in parent payload and delivery journal."""
        key = f"album_{idx}_split"
        dest = self.destination(parent, rt)
        payload = await self._reload_payload(parent.id)
        state = dict(payload.get(key) or {})
        s = self.settings
        target = self._effective_target(rt)
        split_dir = self.job_dir(parent) / f"album_split_{idx}"
        if not state.get("parts"):
            size = path.stat().st_size
            try:
                check_disk_space(s.temp_dir, int(size * 1.3) + 32 * MiB)
                info = await probe_video(path)
            except VideoProcessingError as exc:
                raise PermanentError(f"cannot prepare album video: {exc}") from exc
            if not info.duration_seconds or not info.has_video:
                raise PermanentError("album video has no usable video stream or duration")
            base_parts = max(2, math.ceil(size / target))
            if base_parts > s.video_split_max_parts:
                raise MediaTooLargeError(f"album video needs {base_parts} parts (max {s.video_split_max_parts})")
            async with self._ffmpeg_slots:
                result = await split_adaptive(
                    input_path=path, output_dir=split_dir, info=info, base_parts=base_parts,
                    target_bytes=target, mode=s.video_split_mode, total_timeout=s.video_split_timeout,
                    max_attempts=s.video_split_max_attempts, max_parts=s.video_split_max_parts,
                    preset=s.video_split_preset, verify_decode=s.video_verify_decode,
                )
            parts_meta = []
            for part, pinfo in zip(result.parts, result.infos):
                parts_meta.append({
                    "filename": part.name, "size_bytes": part.stat().st_size,
                    "sha256": await asyncio.to_thread(sha256_file, part),
                    "duration_seconds": pinfo.duration_seconds,
                })
            state = {
                "parts": parts_meta, "split_dir": str(split_dir),
                "title": extract_title(spec.caption, spec.file_name, info),
                "caption": spec.caption, "done": [],
            }
            await self.db.update_payload(parent.id, {key: state})
        done = set(state.get("done", []))
        total = len(state.get("parts", []))
        for i, part in enumerate(state.get("parts", [])):
            if i in done:
                continue
            part_path = Path(state["split_dir"]) / part["filename"]
            if not part_path.is_file():
                raise TransientError(f"album split part missing: {part['filename']}")
            caption = build_part_caption(
                part_index=i, total_parts=total, title=state.get("title") or "",
                original_caption=state.get("caption") or "", label_template=self.settings.part_label,
            )
            part_spec = MediaSpec(
                kind=JobKind.VIDEO, caption=caption, file_name=part["filename"], mime_type="video/mp4",
                size=part["size_bytes"], duration=part.get("duration_seconds"), width=spec.width, height=spec.height,
            )
            self.status.stage(parent.id, f"⬆️ آپلود پارت {i + 1} از {total} به بله")
            await self._send_or_journal(
                parent, rt, phase=f"album_{idx}_part", index=i, destination=dest,
                fingerprint=str(part["sha256"]),
                send=lambda p=part_path, c=caption, ps=part_spec: rt.bale.send_media(dest, p, JobKind.VIDEO, c, ps),
                label="album part",
            )
            done.add(i)
            state["done"] = sorted(done)
            await self.db.update_payload(parent.id, {key: state})
        if self.settings.video_split_cleanup:
            await asyncio.to_thread(shutil.rmtree, split_dir, True)
