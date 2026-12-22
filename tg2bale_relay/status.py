"""Live delivery status shown in a Bale chat: one message per job, edited in place.

Best effort only: a failing status message never affects delivery.
"""

from __future__ import annotations

import asyncio
import logging
import time
from contextvars import ContextVar
from typing import Any

from .bale import extract_message_id
from .logging_setup import redact

logger = logging.getLogger(__name__)

# Set around a Telegram download so the source can report (done_bytes, total_bytes).
download_progress: ContextVar[Any] = ContextVar("download_progress", default=None)
ffmpeg_progress: ContextVar[Any] = ContextVar("ffmpeg_progress", default=None)


class _Entry:
    def __init__(self, client: Any, title: str) -> None:
        self.client, self.title = client, title
        self.stage = "⏳ شروع پردازش"
        self.percent: int | None = None
        self.started = self.stage_started = time.monotonic()
        self.message_id: str | None = None
        self.sent_text = ""
        self.lock = asyncio.Lock()
        self.ticker: asyncio.Task | None = None


class StatusReporter:
    def __init__(self, chat_id: str, interval: float = 5.0) -> None:
        self.chat_id, self.interval = chat_id, interval
        self._jobs: dict[int, _Entry] = {}
        self._message_ids: dict[int, str] = {}  # reused when a job is retried
        self._closing: set[asyncio.Task] = set()

    def start(self, job: Any, client: Any) -> None:
        if not self.chat_id or client is None:
            return
        entry = _Entry(client, f"پیام {job.source_message_id} از {job.source}")
        entry.message_id = self._message_ids.get(job.id)
        self._jobs[job.id] = entry
        entry.ticker = asyncio.create_task(self._tick(entry))

    def stage(self, job_id: int, text: str) -> None:
        entry = self._jobs.get(job_id)
        if entry:
            entry.stage, entry.percent, entry.stage_started = text, None, time.monotonic()

    def progress(self, job_id: int, done: float, total: float) -> None:
        entry = self._jobs.get(job_id)
        if entry and total:
            entry.percent = min(100, int(done * 100 / total))

    def finish(self, job_id: int, text: str, *, keep: bool = False) -> None:
        """Show the final state without blocking the worker. keep=True: a retry will follow."""
        entry = self._jobs.pop(job_id, None)
        if entry is None:
            return
        task = asyncio.create_task(self._finish(job_id, entry, redact(text)[:500], keep))
        self._closing.add(task)
        task.add_done_callback(self._closing.discard)

    async def close(self, timeout: float = 8.0) -> None:
        for job_id in list(self._jobs):
            self.finish(job_id, "⏸ متوقف شد؛ در اجرای بعدی ادامه می‌یابد", keep=True)
        if self._closing:
            await asyncio.wait(set(self._closing), timeout=timeout)

    async def _finish(self, job_id: int, entry: _Entry, text: str, keep: bool) -> None:
        # Taking the lock first lets an in-flight send record its message id.
        async with entry.lock:
            if entry.ticker:
                entry.ticker.cancel()
            total = int(time.monotonic() - entry.started)
            await self._publish(entry, f"{entry.title}\n{text}\nزمان کل: {total} ثانیه")
        if keep and entry.message_id:
            self._message_ids[job_id] = entry.message_id
        else:
            self._message_ids.pop(job_id, None)

    async def _tick(self, entry: _Entry) -> None:
        await asyncio.sleep(1.0)  # very fast jobs only get the final message
        while True:
            async with entry.lock:
                percent = "" if entry.percent is None else f" {entry.percent}٪"
                elapsed = int(time.monotonic() - entry.stage_started)
                # shield: cancelling the ticker must not lose a send that is under way
                await asyncio.shield(
                    self._publish(entry, f"{entry.title}\n{entry.stage}{percent}\n({elapsed} ثانیه)")
                )
            await asyncio.sleep(self.interval)

    async def _publish(self, entry: _Entry, text: str) -> None:
        if text == entry.sent_text:
            return
        try:
            if entry.message_id is None:
                entry.message_id = extract_message_id(await entry.client.send_message(self.chat_id, text))
            else:
                await entry.client.edit_message(self.chat_id, entry.message_id, text)
            entry.sent_text = text
        except Exception as exc:
            logger.warning("status update failed: %s", redact(str(exc))[:200])


class WorkflowStatus:
    """One service status message, periodically edited in place."""

    def __init__(self, client: Any, chat_id: str, interval: float, counts_provider: Any):
        self.client = client
        self.chat_id = chat_id
        self.interval = max(3.0, interval)
        self.counts_provider = counts_provider
        self.started = time.monotonic()
        self.message_id: str | None = None
        self.state = "🟢 سرویس فعال است"
        self.sources = 0
        self.task: asyncio.Task | None = None
        self.closed = False
        self.lock = asyncio.Lock()

    def start(self, sources: int) -> None:
        self.sources = sources
        self.task = asyncio.create_task(self._tick())

    async def close(self, state: str = "⏹ سرویس متوقف شد") -> None:
        self.state = state
        self.closed = True
        if self.task:
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass
        async with self.lock:
            await self._publish()

    async def _tick(self) -> None:
        try:
            while not self.closed:
                async with self.lock:
                    await self._publish()
                await asyncio.sleep(self.interval)
        except asyncio.CancelledError:
            raise

    async def _publish(self) -> None:
        try:
            counts = await self.counts_provider()
            elapsed = int(time.monotonic() - self.started)
            lines = [
                "📡 وضعیت زنده رله تلگرام به بله",
                "",
                self.state,
                f"📥 تعداد منابع: {self.sources}",
                f"⏱ مدت فعالیت: {elapsed} ثانیه",
                "",
                "📊 وضعیت پردازش‌ها:",
            ]
            if isinstance(counts, dict):
                lines.extend(f"• {key}: {value}" for key, value in counts.items())
            else:
                lines.append(str(counts))
            text = "\n".join(lines)
            if self.message_id is None:
                self.message_id = extract_message_id(
                    await self.client.send_message(self.chat_id, text)
                )
            else:
                await self.client.edit_message(self.chat_id, self.message_id, text)
        except Exception as exc:
            logger.warning("workflow status update failed: %s", redact(str(exc))[:200])
