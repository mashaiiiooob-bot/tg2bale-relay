"""Service orchestration: bounded polling loop + worker drain + graceful shutdown."""

from __future__ import annotations

import asyncio
import logging
import signal
import time
from typing import Any, Callable

from .bale import BaleClient
from .config import Settings, TenantConfig
from .db import AsyncDB, Database
from .delivery import DeliveryEngine, TenantRuntime
from .health import build_status, start_health_server
from .worker import WorkerPool
from .status import WorkflowStatus

logger = logging.getLogger(__name__)


async def run_service(settings: Settings, tenants: list[TenantConfig], source_factory: Callable[[AsyncDB], Any]) -> int:
    """Run until RUN_SECONDS elapse (0 = until signalled), then drain and exit.

    `source_factory(db)` must return an object providing: start(), stop(), poll_once(), fetch_message(), download().
    """
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    settings.temp_dir.mkdir(parents=True, exist_ok=True)
    db = Database(settings.db_path)
    adb = AsyncDB(db)
    source = source_factory(adb)
    started = time.time()
    stop, hard_stop = asyncio.Event(), asyncio.Event()
    loop = asyncio.get_running_loop()

    def on_signal(signame: str) -> None:
        logger.warning("received %s; shutting down", signame)
        stop.set()
        if signame == "SIGTERM":
            hard_stop.set()  # CI cancellations only allow a few seconds

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, on_signal, sig.name)
        except NotImplementedError:  # pragma: no cover (non-POSIX)
            pass

    pool: WorkerPool | None = None
    engine: DeliveryEngine | None = None
    health = None
    workflow_status: WorkflowStatus | None = None
    try:
        recovered = await adb.recover_all_processing()
        if recovered:
            logger.warning("recovered %d job(s) interrupted by a previous run", recovered)
        runtimes = {t.id: TenantRuntime(t, BaleClient(t.bale)) for t in tenants}
        status_client = next(iter(runtimes.values())).bale if runtimes else None
        if settings.status_chat_id and status_client is not None:
            workflow_status = WorkflowStatus(
                status_client, settings.status_chat_id,
                settings.status_interval, adb.status_counts
            )
        engine = DeliveryEngine(settings, adb, runtimes, source)
        pool = WorkerPool(settings, adb, engine)
        await source.start()
        health = await start_health_server(
            settings.health_host, settings.health_port, lambda: build_status(adb, settings, started)
        )
        pool.start()
        if workflow_status is not None:
            workflow_status.start(len(tenants))
        deadline = time.monotonic() + settings.run_seconds if settings.run_seconds else None
        logger.info("relay started: tenants=%d workers=%d run_seconds=%d", len(tenants), settings.workers, settings.run_seconds)
        while not stop.is_set() and (deadline is None or time.monotonic() < deadline):
            try:
                await source.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("poll cycle failed")
            try:
                await asyncio.wait_for(stop.wait(), timeout=settings.poll_interval)
            except asyncio.TimeoutError:
                pass
        logger.info("polling stopped; draining queue (up to %ds)", settings.drain_seconds)
        pool.request_stop()
        if hard_stop.is_set() or not await pool.join(settings.drain_seconds):
            logger.warning("drain incomplete; cancelling in-flight jobs (they are released, not lost)")
            await pool.cancel()
        counts = await adb.status_counts()
        if workflow_status is not None:
            await workflow_status.close("✅ صف تخلیه شد؛ سرویس پایان یافت")
        logger.info("relay finished: %s", counts)
        return 0
    finally:
        if pool is not None:
            await pool.cancel()
        if workflow_status is not None and not workflow_status.closed:
            await workflow_status.close("⏹ سرویس متوقف شد")
        if engine is not None:
            await engine.status.close()
        if health is not None:
            health.close()
        await source.stop()
        db.close()
