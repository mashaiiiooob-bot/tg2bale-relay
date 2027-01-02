"""Delivery engine: text, single media and large-video split delivery with crash recovery."""

from __future__ import annotations

import asyncio
import base64
import logging
import math
import os
import re
import shutil
import urllib.error
import urllib.parse
import urllib.request
import json as _json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from .bale import BaleClient, extract_message_id, looks_like_caption_error
from .config import Settings, TenantConfig
from .db import AsyncDB
from .errors import MediaTooLargeError, PermanentError, RelayError, TransientError, VideoProcessingError
from .journal import UploadJournal
from .models import Job, JobKind, MediaSpec
from .status import StatusReporter, download_progress, ffmpeg_progress
from .video_split import (
    build_part_caption,
    check_disk_space,
    extract_title,
    probe_video,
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


class DeliveryEngine:
    def __init__(
        self,
        settings: Settings,
        db: AsyncDB,
        runtimes: dict[str, TenantRuntime],
        fetcher: MediaFetcher,
        journal: UploadJournal | None = None,
    ) -> None:
        self.settings = settings
        self.db = db
        self.runtimes = runtimes
        self.fetcher = fetcher
        self.status = StatusReporter(settings.status_chat_id, settings.status_interval)
        self.journal = journal or UploadJournal(settings.journal_dir)
        self._ffmpeg_slots = asyncio.Semaphore(settings.video_split_max_concurrent)

    # ------------------------------------------------------------ paths
    @staticmethod
    def destination(job: Job, rt: TenantRuntime) -> str:
        return job.destination_chat_id or rt.config.bale.chat_id

    def job_dir(self, job: Job) -> Path:
        return self.settings.temp_dir / job.tenant_id / f"job_{job.id}"

    async def discard(self, job: Job) -> None:
        await asyncio.to_thread(shutil.rmtree, self.job_dir(job), True)

    # ------------------------------------------------------------ entry
    async def process(self, job: Job) -> None:
        rt = self.runtimes.get(job.tenant_id)
        if rt is None:
            raise PermanentError(f"unknown tenant {job.tenant_id!r}")
        if rt.config.standby_state_url and await self._standby_already_posted(job, rt):
            logger.info("standby: primary path already posted, skipping", extra={"job_id": job.id})
            job.payload["duplicate"] = True
            return
        if job.kind == JobKind.TEXT:
            await self._deliver_text(job, rt)
            await self._standby_writeback(job, rt)
            return
        if "media" not in job.payload:
            raise PermanentError("media job without media spec")
        spec = MediaSpec.from_dict(job.payload["media"])
        split = await self.db.get_split_by_job(job.id)
        if split is not None:
            await self._resume_split(job, rt, spec, split)
        else:
            path = await self._ensure_source(job, rt, spec)
            if self._should_split(spec, path.stat().st_size, rt):
                await self._split_and_deliver(job, rt, spec, path)
            else:
                await self._deliver_single(job, rt, spec, path)
        if self.settings.video_split_cleanup or not split:
            await self.discard(job)
        await self._standby_writeback(job, rt)


    # ------------------------------------------------------------ standby
    @staticmethod
    def _norm_source(value: Any) -> str:
        text = str(value or "").strip().lower()
        for prefix in ("https://t.me/", "http://t.me/", "t.me/"):
            if text.startswith(prefix):
                text = text[len(prefix):]
        return text.strip("/").lstrip("@")

    @classmethod
    def _standby_applies(cls, job: Job, rt: TenantRuntime,
                         doc: dict[str, Any] | None = None) -> bool:
        """True only for the one source the standby watermark belongs to.

        A tenant can carry routes for many sources (e.g. the warroom tenant
        also relays other war-news channels to the same Bale channel).
        Message IDs are per-channel, so applying the @warroom watermark to
        another channel both skips its messages as 'already posted' and,
        via write-back, corrupts the watermark with that channel's IDs
        (observed 2027-01-02: watermark pushed to 126345 while @warroom
        was at 31659). The configured standby_source decides; the state
        doc's own "source" field is a second, independent check.
        """
        configured = cls._norm_source(getattr(rt.config, "standby_source", ""))
        if configured and cls._norm_source(job.source) != configured:
            return False
        if doc is not None:
            doc_source = cls._norm_source(doc.get("source"))
            if doc_source and cls._norm_source(job.source) != doc_source:
                return False
        return True

    @staticmethod
    def _parse_raw_github(url: str) -> tuple[str, str, str, str] | None:
        """raw.githubusercontent.com/<owner>/<repo>/<branch>/<path> -> parts."""
        parsed = urllib.parse.urlparse(url)
        if parsed.netloc != "raw.githubusercontent.com":
            return None
        parts = [urllib.parse.unquote(x) for x in parsed.path.split("/") if x]
        if len(parts) < 4:
            return None
        return parts[0], parts[1], parts[2], "/".join(parts[3:])

    @staticmethod
    def _github_token() -> str | None:
        return os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN") or None

    def _standby_api_url(self, rt: TenantRuntime) -> tuple[str, str] | None:
        """(contents API url, branch) for the standby state file, if usable."""
        parsed = self._parse_raw_github(rt.config.standby_state_url or "")
        if parsed is None or not self._github_token():
            return None
        owner, repo, branch, path = parsed
        quoted = "/".join(urllib.parse.quote(x) for x in path.split("/"))
        return (f"https://api.github.com/repos/{owner}/{repo}/contents/{quoted}"
                f"?ref={urllib.parse.quote(branch)}", branch)

    def _api_request(self, url: str, method: str = "GET",
                     payload: dict[str, Any] | None = None) -> dict[str, Any]:
        data = _json.dumps(payload).encode() if payload is not None else None
        req = urllib.request.Request(url, data=data, method=method, headers={
            "User-Agent": "tg2bale-relay-standby",
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {self._github_token()}",
            "Content-Type": "application/json",
        })
        with urllib.request.urlopen(req, timeout=15) as resp:
            return _json.loads(resp.read().decode("utf-8"))

    def _fetch_standby_state(self, rt: TenantRuntime) -> tuple[dict[str, Any], str | None]:
        """(state doc, blob sha or None). Prefers the GitHub contents API
        (uncached) over the raw URL (CDN-cached). Raises on failure."""
        api = self._standby_api_url(rt)
        if api is not None:
            doc = self._api_request(api[0])
            content = base64.b64decode(doc["content"]).decode("utf-8")
            return _json.loads(content), doc.get("sha")
        req = urllib.request.Request(rt.config.standby_state_url,
                                     headers={"User-Agent": "tg2bale-relay-standby"})
        with urllib.request.urlopen(req, timeout=15) as resp:
            return _json.loads(resp.read().decode("utf-8")), None

    async def _standby_already_posted(self, job: Job, rt: TenantRuntime) -> bool:
        """Standby tenants only deliver if the primary path has not already
        posted this source message, as recorded in a small state file
        ({"last_posted_source_id": N}) maintained by the primary path and by
        this relay's own write-back. Fail CLOSED: if the state cannot be
        confirmed, raise TransientError so the job retries later instead of
        risking a duplicate post."""
        if not self._standby_applies(job, rt):
            return False
        try:
            doc, _sha = await asyncio.to_thread(self._fetch_standby_state, rt)
            if not self._standby_applies(job, rt, doc):
                return False
            value = doc.get("last_posted_source_id")
            last_posted = int(value) if value is not None else None
        except Exception as exc:
            raise TransientError(f"standby state check failed, retrying: {exc}") from exc
        return last_posted is not None and last_posted >= job.source_message_id

    async def _standby_writeback(self, job: Job, rt: TenantRuntime) -> None:
        """After this relay delivers a standby message, record it in the
        shared state file (raise-only) so the primary path and future relay
        runs can see it and never repeat it. Best-effort: the message is
        already delivered, so failures only log."""
        if not rt.config.standby_state_url or self._standby_api_url(rt) is None:
            return
        if not self._standby_applies(job, rt):
            return
        def write() -> None:
            api_url, branch = self._standby_api_url(rt)  # type: ignore[misc]
            put_url = api_url.split("?")[0]
            for _attempt in range(3):
                doc, sha = self._fetch_standby_state(rt)
                if not self._standby_applies(job, rt, doc):
                    return
                current = doc.get("last_posted_source_id")
                if current is not None and int(current) >= job.source_message_id:
                    return
                doc["last_posted_source_id"] = job.source_message_id
                body = (_json.dumps(doc, ensure_ascii=False) + "\n").encode()
                try:
                    self._api_request(put_url, method="PUT", payload={
                        "message": f"WarRoom standby state: posted up to {job.source_message_id}",
                        "content": base64.b64encode(body).decode(),
                        "sha": sha,
                        "branch": branch,
                    })
                    return
                except urllib.error.HTTPError as exc:
                    if exc.code != 409:
                        raise
            raise RuntimeError("standby write-back kept conflicting (409)")
        try:
            await asyncio.to_thread(write)
        except Exception as exc:
            logger.warning("standby write-back failed: %s", exc, extra={"job_id": job.id})

    # ------------------------------------------------------------- text
    async def _deliver_text(self, job: Job, rt: TenantRuntime) -> None:
        chunks = split_text(str(job.payload.get("text", "")))
        if not chunks:
            raise PermanentError("empty text message")
        done = int(job.payload.get("chunks_done", 0))
        for index in range(done, len(chunks)):
            await rt.bale.send_message(self.destination(job, rt), chunks[index])
            await self.db.update_payload(job.id, {"chunks_done": index + 1})

    # ------------------------------------------------------------ source
    async def _ensure_source(self, job: Job, rt: TenantRuntime, spec: MediaSpec) -> Path:
        src_dir = self.job_dir(job) / "source"
        src_dir.mkdir(parents=True, exist_ok=True)
        target = src_dir / safe_filename(spec.file_name, f"media_{job.source_message_id}.bin")
        if target.is_file() and target.stat().st_size > 0 and (
            spec.size is None or target.stat().st_size == spec.size
        ):
            return target
        if spec.size and spec.size > self.settings.max_download_bytes:
            raise MediaTooLargeError(f"source is {spec.size} bytes, MAX_DOWNLOAD_BYTES is {self.settings.max_download_bytes}")
        message = await self.fetcher.fetch_message(rt.config, job.source, job.source_message_id)
        if message is None:
            raise PermanentError("source message no longer available")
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
        if not path.is_file() or path.stat().st_size == 0:
            raise TransientError("download produced no data")
        return path

    # ------------------------------------------------------------ single
    def _should_split(self, spec: MediaSpec, size: int, rt: TenantRuntime) -> bool:
        if not self.settings.video_split_enabled or spec.kind != JobKind.VIDEO:
            return False
        is_mp4 = (spec.mime_type or "").lower() == "video/mp4"
        limit = rt.config.bale.video_max_bytes if is_mp4 else rt.config.bale.file_max_bytes
        return size > limit

    async def _deliver_single(self, job: Job, rt: TenantRuntime, spec: MediaSpec, path: Path) -> None:
        cfg = rt.config.bale
        destination = self.destination(job, rt)
        size = path.stat().st_size
        kind = spec.kind
        if kind == JobKind.PHOTO and size > cfg.photo_max_bytes:
            kind = JobKind.DOCUMENT
        if kind == JobKind.VIDEO and (spec.mime_type or "").lower() != "video/mp4":
            kind = JobKind.DOCUMENT
        limit = {JobKind.PHOTO: cfg.photo_max_bytes, JobKind.VIDEO: cfg.video_max_bytes}.get(kind, cfg.file_max_bytes)
        if size > limit:
            if rt.config.send_unsupported_notice:
                try:
                    await rt.bale.send_message(destination, f"⚠️ {spec.file_name or 'file'} is too large to relay ({size} bytes)")
                except RelayError:
                    pass
            raise MediaTooLargeError(f"{kind.value} is {size} bytes, tenant limit {limit}")

        caption = spec.caption.strip()
        inline_caption = caption if len(caption) <= CAPTION_LIMIT else ""
        if not job.payload.get("media_sent"):
            digest = await asyncio.to_thread(sha256_file, path)
            # Scoped to this source message (crash protection), so a different message that
            # reuses the same file is still delivered. CONTENT_DEDUP=true restores global dedup.
            dedup_key = destination
            if os.environ.get("CONTENT_DEDUP", "true").lower() != "true":
                dedup_key = f"{destination}|{job.source}|{job.source_message_id}"
            if await self.db.get_media_hash(job.tenant_id, dedup_key, digest) is not None:
                logger.info("duplicate content, skipping send", extra={"job_id": job.id})
                self.status.stage(job.id, "♻️ فایل تکراری")
                job.payload["duplicate"] = True
                return
            self.status.stage(job.id, f"⬆️ در حال آپلود به بله ({size / MiB:.1f} مگابایت)")
            try:
                result = await rt.bale.send_media(destination, path, kind, inline_caption, spec)
            except PermanentError as exc:
                if inline_caption and not isinstance(exc, MediaTooLargeError) and looks_like_caption_error(exc):
                    result = await rt.bale.send_media(destination, path, kind, "", spec)
                    inline_caption, caption = "", caption
                else:
                    raise
            await self.db.store_media_hash(job.tenant_id, dedup_key, digest, extract_message_id(result))
            await self.db.update_payload(job.id, {"media_sent": True})
        if caption and not inline_caption:
            for index, chunk in enumerate(split_text(caption)):
                if index >= int(job.payload.get("caption_chunks_done", 0)):
                    await rt.bale.send_message(destination, chunk)
                    await self.db.update_payload(job.id, {"caption_chunks_done": index + 1})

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
                lambda done: self.status.progress(
                    job.id, done, info.duration_seconds or 1.0
                )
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
        # Split files are gone (ephemeral runner / cleanup). Re-create them with the SAME plan.
        logger.warning("split files missing for job %s; rebuilding with stored plan", job.id)
        delivered = [p for p in parts if p["status"] == "done"]
        path = await self._ensure_source(job, rt, spec)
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
                await self.db.mark_part_done(part["id"], None, "assumed delivered (ambiguous, skip policy)")
                continue
            if ambiguous:
                logger.warning("part %d outcome unknown; resending (possible duplicate)", part["part_index"] + 1, extra={"job_id": job.id})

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
