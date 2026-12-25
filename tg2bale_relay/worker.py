"""Worker pool: claims jobs, enforces timeouts, schedules retries, runs maintenance."""

from __future__ import annotations

import asyncio
import logging
import shutil
import time
import uuid
from pathlib import Path

from .config import Settings
from .db import AsyncDB
from .delivery import DeliveryEngine
from .errors import PermanentError, TransientError
from .models import Job

logger = logging.getLogger(__name__)


def backoff_delay(attempts: int, base: float, cap: float) -> float:
    return min(cap, base * (2 ** max(0, attempts - 1)))


def cleanup_temp(temp_dir: Path, max_age: float, active_job_ids: set[int], in_flight: set[int]) -> int:
    """Remove stale job directories. Never touches jobs that are pending/processing or running now."""
    removed = 0
    if not temp_dir.exists():
        return 0
    cutoff = time.time() - max_age
    for path in temp_dir.glob("*/job_*"):
        try:
            job_id = int(path.name.split("_", 1)[1])
        except (ValueError, IndexError):
            continue
        if job_id in active_job_ids or job_id in in_flight:
            continue
        try:
            if path.is_dir() and path.stat().st_mtime < cutoff:
                shutil.rmtree(path, ignore_errors=True)
                removed += 1
        except OSError:
            continue
    # orphan tenant dirs older than cutoff (best-effort janitor)
    for path in temp_dir.glob("*"):
        try:
            if path.is_dir() and path.stat().st_mtime < cutoff and not any(path.glob("job_*")):
                shutil.rmtree(path, ignore_errors=True)
                removed += 1
        except OSError:
            continue
    return removed


class WorkerPool:
    def __init__(self, settings: Settings, db: AsyncDB, engine: DeliveryEngine) -> None:
        self.settings, self.db, self.engine = settings, db, engine
        self.owner = f"relay-{uuid.uuid4().hex[:8]}"
        self.in_flight: set[int] = set()
        self._stopping = asyncio.Event()
        self._tasks: list[asyncio.Task] = []

    @property
    def lease_seconds(self) -> float:
        return self.settings.job_timeout_seconds + 120

    def start(self) -> None:
        self._tasks = [asyncio.create_task(self._worker(i), name=f"worker-{i}") for i in range(self.settings.workers)]
        self._tasks.append(asyncio.create_task(self._maintenance(), name="maintenance"))

    def request_stop(self) -> None:
        """Stop claiming new work once the queue has nothing runnable; running jobs finish."""
        self._stopping.set()

    async def join(self, timeout: float) -> bool:
        workers = [t for t in self._tasks if t.get_name().startswith("worker")]
        done, pending = await asyncio.wait(workers, timeout=timeout)
        return not pending

    async def cancel(self) -> None:
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def _worker(self, index: int) -> None:
        while True:
            try:
                job = await self.db.claim_job(self.owner, self.lease_seconds)
                if job is None:
                    if self._stopping.is_set():
                        return
                    await asyncio.sleep(0.2)
                    continue
                await self._run(job)
            except Exception:  # e.g. SQLite busy/full: a dead worker would stall the queue
                logger.exception("worker loop error; continuing")
                await asyncio.sleep(2)

    async def _run(self, job: Job) -> None:
        extra = {"job_id": job.id, "tenant_id": job.tenant_id}
        self.in_flight.add(job.id)
        status = self.engine.status
        runtime = self.engine.runtimes.get(job.tenant_id)
        status.start(job, runtime.bale if runtime else None)
        try:
            await asyncio.wait_for(self.engine.process(job), timeout=self.settings.job_timeout_seconds)
            await self.db.complete_job(job.id)
            logger.info("job done", extra=extra)
            status.finish(job.id, "♻️ تکراری بود و دوباره ارسال نشد" if job.payload.get("duplicate") else "✅ ارسال شد")
        except asyncio.CancelledError:
            await asyncio.shield(self.db.release_job(job.id))
            status.finish(job.id, "⏸ متوقف شد؛ بعداً ادامه می‌یابد", keep=True)
            logger.warning("job cancelled; released without consuming an attempt", extra=extra)
            raise
        except asyncio.TimeoutError:
            await self._retry(job, "job timed out", None)
        except TransientError as exc:
            await self._retry(job, str(exc), exc.retry_after)
        except PermanentError as exc:
            await self.db.fail_job(job.id, str(exc))
            await self.db.add_audit(
                level="error", code="job_permanent_failure", detail=str(exc),
                tenant_id=job.tenant_id, source=job.source,
                source_message_id=job.source_message_id, job_id=job.id,
            )
            status.finish(job.id, f"❌ ناموفق: {exc}")
            await self.engine.discard(job)
            logger.error("job failed permanently: %s", exc, extra=extra)
        except Exception as exc:
            logger.exception("unexpected error", extra=extra)
            await self._retry(job, f"{type(exc).__name__}: {exc}", None)
        finally:
            self.in_flight.discard(job.id)

    async def _retry(self, job: Job, error: str, retry_after: float | None) -> None:
        # Poison-job parking: a dead-letter job stays visible but cannot block its source forever.
        if self.settings.park_after_attempts > 0 and job.attempts >= self.settings.park_after_attempts:
            await self.db.park_job(job.id, error)
            await self.db.add_audit(
                level="error", code="job_parked",
                detail=f"parked after {job.attempts} attempts: {error}",
                tenant_id=job.tenant_id, source=job.source,
                source_message_id=job.source_message_id, job_id=job.id,
            )
            await self.engine.discard(job)
            self.engine.status.finish(job.id, f"🗑 متوقف و آرشیو شد: {error}")
            logger.error("job parked after %d attempts: %s", job.attempts, error, extra={"job_id": job.id})
            return
        delay = max(retry_after or 0, backoff_delay(job.attempts, self.settings.retry_base_seconds, self.settings.retry_max_seconds))
        status = await self.db.retry_job(job.id, error, delay)
        if status == "failed":
            await self.db.add_audit(
                level="error", code="job_failed",
                detail=f"exhausted {job.max_attempts} attempts: {error}",
                tenant_id=job.tenant_id, source=job.source,
                source_message_id=job.source_message_id, job_id=job.id,
            )
            await self.engine.discard(job)
            self.engine.status.finish(job.id, f"❌ ناموفق بعد از چند تلاش: {error}")
            logger.error("job exhausted %d attempts: %s", job.max_attempts, error, extra={"job_id": job.id})
        else:
            self.engine.status.finish(job.id, f"🔁 خطا؛ تلاش دوباره تا {delay:.0f} ثانیه دیگر: {error}", keep=True)
            logger.warning("job will retry in %.0fs: %s", delay, error, extra={"job_id": job.id})

    async def maintenance_once(self) -> None:
        recovered = await self.db.recover_expired()
        if recovered:
            logger.warning("recovered %d expired lease(s)", recovered)
        active = await self.db.active_job_ids()
        removed = await asyncio.to_thread(
            cleanup_temp, self.settings.temp_dir, self.settings.temp_max_age_seconds, active, set(self.in_flight)
        )
        if removed:
            logger.info("removed %d stale temp dir(s)", removed)
        await self.db.purge(self.settings.job_retention_days)

    async def _maintenance(self) -> None:
        while True:
            try:
                await self.maintenance_once()
            except Exception:
                logger.exception("maintenance failed")
            await asyncio.sleep(60)
