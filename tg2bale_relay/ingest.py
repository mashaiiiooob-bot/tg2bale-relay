"""Reliable multi-source ingestion.

Invariant: a source cursor only advances in the same SQLite transaction that records
every message up to it, either as a job or in the ``ingest_skips`` ledger.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Callable

logger = logging.getLogger(__name__)

PAGE = 200                  # messages per history request
CHUNK = 50                  # commit interval inside a page
MAX_PAGES = 10              # per cycle, so one busy source cannot hold a slot forever
CONCURRENCY = 8
POLL_TIMEOUT = 180.0
CYCLE_WAIT = 10.0           # slower sources keep running in the background
MAX_BACKOFF = 300.0
RETRY_EXHAUSTED_AFTER = 3600.0
RETRY_EXHAUSTED_WINDOW = 7 * 86400.0

SCHEMA = (
    """CREATE TABLE IF NOT EXISTS ingest_skips (
        tenant_id TEXT NOT NULL, source TEXT NOT NULL, source_message_id INTEGER NOT NULL,
        reason TEXT NOT NULL, created_at REAL NOT NULL,
        PRIMARY KEY (tenant_id, source, source_message_id))""",
    """CREATE TABLE IF NOT EXISTS source_state (
        tenant_id TEXT NOT NULL, source TEXT NOT NULL,
        last_poll_at REAL, last_success_at REAL, last_seen_id INTEGER,
        discovered INTEGER NOT NULL DEFAULT 0, catching_up INTEGER NOT NULL DEFAULT 0,
        backlog INTEGER NOT NULL DEFAULT 0, last_error TEXT, last_error_at REAL,
        PRIMARY KEY (tenant_id, source))""",
)


def ensure_schema(db: Any) -> None:
    with db._tx() as c:
        for statement in SCHEMA:
            c.execute(statement)


def set_state(db: Any, tenant: str, source: str, **values: Any) -> None:
    with db._tx() as c:
        _set_state(c, tenant, source, values)


def _set_state(c: Any, tenant: str, source: str, values: dict[str, Any]) -> None:
    c.execute("INSERT OR IGNORE INTO source_state(tenant_id, source) VALUES (?,?)", (tenant, source))
    sets = ",".join(f"{key}=?" for key in values)
    c.execute(f"UPDATE source_state SET {sets} WHERE tenant_id=? AND source=?", (*values.values(), tenant, source))


def commit_batch(db: Any, tenant: str, source: str, items: list[dict[str, Any]], skips: list[tuple[int, str]],
                 cursor: int, max_attempts: int, route_id: str, destination: str,
                 delay_seconds: float = 0) -> tuple[int, int]:
    """Record jobs, skips and the cursor atomically. Returns (inserted, duplicates)."""
    now = time.time()
    inserted = 0
    with db._tx() as c:
        for item in items:
            # Only a true duplicate is ignored; any other constraint error rolls the batch back.
            inserted += c.execute(
                """INSERT INTO jobs(tenant_id, source, source_message_id, kind, payload, max_attempts,
                   next_run_at, created_at, updated_at, route_id, destination_chat_id)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(tenant_id, source, source_message_id) DO NOTHING""",
                (tenant, source, item["source_message_id"], item["kind"],
                 json.dumps(item["payload"], ensure_ascii=False), max_attempts,
                 now + max(0.0, delay_seconds), now, now,
                 route_id, destination),
            ).rowcount
        for message_id, reason in skips:
            c.execute("INSERT OR IGNORE INTO ingest_skips VALUES (?,?,?,?,?)",
                      (tenant, source, message_id, reason, now))
        db._upsert_cursor(c, tenant, source, cursor)
        _set_state(c, tenant, source, {"last_seen_id": cursor})
        c.execute("UPDATE source_state SET discovered=discovered+? WHERE tenant_id=? AND source=?",
                  (len(items) + len(skips), tenant, source))
    return inserted, len(items) - inserted


def sync_config_routes(db: Any, tenants: list[Any]) -> int:
    """Create routes for configured sources that never had one (never revives removed/edited ones)."""
    now, added = time.time(), 0
    with db._tx() as c:
        known = {(r["tenant_id"], r["source"].lower()) for r in c.execute("SELECT tenant_id, source FROM routes")}
        for r in c.execute("SELECT r.tenant_id, a.details FROM route_audit a JOIN routes r USING(route_id)").fetchall():
            old = json.loads(r["details"] or "{}").get("source")
            if old:
                known.add((r["tenant_id"], old.lower()))
        for tenant in tenants:
            for source in tenant.sources:
                if (tenant.id, source.lower()) in known:
                    continue
                route_id = uuid.uuid4().hex
                c.execute(
                    "INSERT INTO routes(route_id,tenant_id,source,destination_chat_id,enabled,revision,"
                    "created_at,updated_at) VALUES (?,?,?,?,1,1,?,?)",
                    (route_id, tenant.id, source, tenant.bale.chat_id, now, now))
                c.execute("INSERT INTO route_audit(route_id,action,details,created_at) VALUES (?,?,?,?)",
                          (route_id, "config_import", json.dumps({"source": source}), now))
                known.add((tenant.id, source.lower()))
                added += 1
                logger.info("imported configured source", extra={
                    "tenant_id": tenant.id, "source": source, "route_id": route_id})
    return added


def requeue_exhausted(db: Any) -> int:
    """Jobs that ran out of retries (e.g. a long outage) get one more attempt each hour, for 7 days."""
    now = time.time()
    with db._tx() as c:
        return c.execute(
            """UPDATE jobs SET status='pending', attempts=max_attempts-1, next_run_at=?, updated_at=?
               WHERE status='failed' AND attempts>=max_attempts AND updated_at<? AND created_at>?""",
            (now, now, now - RETRY_EXHAUSTED_AFTER, now - RETRY_EXHAUSTED_WINDOW),
        ).rowcount


def report(db: Any) -> list[dict[str, Any]]:
    ensure_schema(db)
    rows = db._all(
        """SELECT r.route_id, r.tenant_id, r.source, r.enabled, cu.last_id AS cursor,
             s.last_success_at, s.last_seen_id, s.discovered, s.catching_up, s.backlog, s.last_error,
             (SELECT COUNT(*) FROM jobs j WHERE j.tenant_id=r.tenant_id AND j.source=r.source
                AND j.status IN ('pending','processing')) AS pending,
             (SELECT COUNT(*) FROM jobs j WHERE j.tenant_id=r.tenant_id AND j.source=r.source
                AND j.status='failed') AS failed,
             (SELECT COUNT(*) FROM ingest_skips k WHERE k.tenant_id=r.tenant_id AND k.source=r.source) AS skipped
           FROM routes r
           LEFT JOIN cursors cu ON cu.tenant_id=r.tenant_id AND cu.source=r.source
           LEFT JOIN source_state s ON s.tenant_id=r.tenant_id AND s.source=r.source
           WHERE r.archived_at IS NULL ORDER BY r.tenant_id, r.source""")
    out = []
    for row in rows:
        item = dict(row)
        if not item["enabled"]:
            item["state"] = "paused"
        elif item["last_error"]:
            item["state"] = "error"
        elif item["last_success_at"] is None:
            item["state"] = "never polled"
        else:
            item["state"] = "catching up" if item["catching_up"] else "idle"
        out.append(item)
    return out


def format_report(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return "هنوز مسیری ثبت نشده است."
    blocks = []
    for r in rows:
        ok = r["last_success_at"]
        age = "—" if ok is None else f"{int(time.time() - ok)}s"
        block = (f"📥 {r['source']} [{r['tenant_id']}] — {r['state']}\n"
                 f"last ok: {age} | cursor: {r['cursor']} | last seen: {r['last_seen_id']}\n"
                 f"found: {r['discovered'] or 0} | pending: {r['pending']} | failed: {r['failed']}"
                 f" | skipped: {r['skipped']} | backlog≈{r['backlog'] or 0}")
        if r["last_error"]:
            block += f"\nerror: {r['last_error'][:160]}"
        blocks.append(block)
    return "\n\n".join(blocks)


class Ingestor:
    def __init__(self, source: Any, classify: Callable[[Any], Any]) -> None:
        self.src = source            # TelegramSource: client, settings, db (AsyncDB), tenants, _entity
        self.classify = classify
        self.tasks: dict[tuple[str, str], asyncio.Task] = {}
        self.retry_at: dict[tuple[str, str], float] = {}
        self.failures: dict[tuple[str, str], int] = {}
        self.slots = asyncio.Semaphore(CONCURRENCY)
        self.inserted = 0
        self.ready = False
        self.maintained = 0.0

    @property
    def db(self) -> Any:
        return self.src.db._db

    async def _run(self, fn: Callable, *args: Any, **kwargs: Any) -> Any:
        return await asyncio.to_thread(fn, *args, **kwargs)

    async def poll_once(self) -> int:
        client = self.src.client
        if hasattr(client, "is_connected") and not client.is_connected():
            logger.warning("telegram disconnected; reconnecting")
            await client.connect()
        if not self.ready:
            await self._run(ensure_schema, self.db)
            await self._run(sync_config_routes, self.db, self.src.tenants)
            self.ready = True
        if time.monotonic() - self.maintained > 60:
            self.maintained = time.monotonic()
            if count := await self._run(requeue_exhausted, self.db):
                logger.warning("requeued jobs that had exhausted retries", extra={"count": count})

        tenants = {t.id: t for t in self.src.tenants}
        self.tasks = {k: t for k, t in self.tasks.items() if not t.done()}
        for route in await self.src.db.active_routes():
            tenant = tenants.get(str(route["tenant_id"]))
            if tenant is None:
                logger.error("route references unknown tenant", extra={
                    "route_id": route["route_id"], "tenant_id": route["tenant_id"]})
                continue
            key = (tenant.id, str(route["source"]))
            if key not in self.tasks and time.monotonic() >= self.retry_at.get(key, 0):
                self.tasks[key] = asyncio.create_task(self._guarded(tenant, dict(route)))
        if self.tasks:
            await asyncio.wait(self.tasks.values(), timeout=CYCLE_WAIT)
        done, self.inserted = self.inserted, 0
        return done

    async def close(self) -> None:
        for task in self.tasks.values():
            task.cancel()
        await asyncio.gather(*self.tasks.values(), return_exceptions=True)
        self.tasks.clear()

    async def _guarded(self, tenant: Any, route: dict[str, Any]) -> None:
        source = str(route["source"])
        key = (tenant.id, source)
        ids = {"tenant_id": tenant.id, "source": source, "route_id": route["route_id"]}
        try:
            async with self.slots:
                await self._run(set_state, self.db, tenant.id, source, last_poll_at=time.time())
                await asyncio.wait_for(self._poll(tenant, route, ids), POLL_TIMEOUT)
            self.failures.pop(key, None)
            await self._run(set_state, self.db, tenant.id, source,
                            last_success_at=time.time(), last_error=None)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            count = self.failures[key] = self.failures.get(key, 0) + 1
            flood = getattr(exc, "seconds", None)  # telethon FloodWaitError
            delay = flood + 1 if isinstance(flood, int) else min(MAX_BACKOFF, 5 * 2 ** min(count - 1, 6))
            self.retry_at[key] = time.monotonic() + delay
            self.src._entities.pop(source, None)  # resolve again next time
            error = f"{type(exc).__name__}: {exc}"[:300]
            logger.error("source poll failed", extra={**ids, "error": error, "failures": count, "retry_in": delay})
            try:
                await self._run(set_state, self.db, tenant.id, source, last_error=error, last_error_at=time.time())
            except Exception:
                logger.exception("could not record source error", extra=ids)

    async def _baseline(self, entity: Any, route: dict[str, Any]) -> int:
        """Starting cursor for a source that has none."""
        backfill = self.src.settings.backfill_limit
        if backfill:
            latest = await self.src.client.get_messages(entity, limit=1)
            return max(0, (latest[0].id if latest else 0) - backfill)
        # last message posted BEFORE the route existed: nothing sent after adding it is missed
        created = datetime.fromtimestamp(route["created_at"], tz=timezone.utc)
        before = await self.src.client.get_messages(entity, limit=1, offset_date=created)
        return before[0].id if before else 0

    def _decide(self, msg: Any, tenant: Any) -> tuple[dict[str, Any] | None, str | None]:
        """(job item or None, skip reason or None)."""
        def job(kind: str, payload: dict[str, Any]) -> dict[str, Any]:
            return {"source_message_id": msg.id, "kind": kind, "payload": payload}

        max_age = self.src.settings.max_message_age_hours * 3600
        if max_age and msg.date is not None and time.time() - msg.date.timestamp() > max_age:
            return None, "older_than_MAX_MESSAGE_AGE_HOURS"
        classified = self.classify(msg)
        if classified is not None:
            return job(classified[0].value, classified[1]), None
        if getattr(msg, "action", None) is not None:
            return None, "service_message"
        text = (getattr(msg, "raw_text", None) or "").strip()
        if text:  # link previews and other non-file media: deliver the text
            return job("text", {"text": text}), None
        media = getattr(msg, "media", None)
        reason = "empty_message" if media is None else (
            "sticker" if getattr(msg, "sticker", None) is not None else f"unsupported:{type(media).__name__}")
        if tenant.send_unsupported_notice and media is not None:
            return job("text", {"text": f"⚠️ پیام {msg.id} قابل انتقال نبود ({reason})"}), reason
        return None, reason

    async def _poll(self, tenant: Any, route: dict[str, Any], ids: dict[str, Any]) -> None:
        source = ids["source"]
        entity = await self.src._entity(source)
        cursor = await self.src.db.get_cursor(tenant.id, source)
        if cursor is None:
            cursor = await self._baseline(entity, route)
            await self.src.db.set_cursor(tenant.id, source, cursor)
            logger.info("cursor initialised", extra={**ids, "cursor": cursor})
        for _page in range(MAX_PAGES):
            start, seen = cursor, 0
            items: list[dict[str, Any]] = []
            skips: list[tuple[int, str]] = []
            newest = cursor

            async def flush() -> None:
                nonlocal cursor
                if newest <= cursor:
                    return
                # Standby delay belongs to the ONE standby source only;
                # other routes on the same tenant deliver immediately.
                standby_source = str(getattr(tenant, "standby_source", "") or "")
                delay = float(getattr(tenant, "standby_delay_seconds", 0) or 0)
                if standby_source and source.lower().lstrip("@") != standby_source.lower().lstrip("@"):
                    delay = 0.0
                inserted, duplicates = await self._run(
                    commit_batch, self.db, tenant.id, source, items, skips, newest,
                    self.src.settings.max_attempts, str(route["route_id"]), str(route["destination_chat_id"]),
                    delay)
                self.inserted += inserted
                logger.info("batch committed", extra={
                    **ids, "cursor_before": cursor, "cursor_after": newest, "discovered": len(items) + len(skips),
                    "jobs_inserted": inserted, "duplicates": duplicates, "filtered": len(skips),
                    "accepted_ids": [i["source_message_id"] for i in items], "filtered_ids": skips})
                cursor = newest
                items.clear()
                skips.clear()

            try:
                async for msg in self.src.client.iter_messages(entity, min_id=cursor, reverse=True, limit=PAGE):
                    seen += 1
                    try:
                        item, reason = self._decide(msg, tenant)
                    except Exception as exc:  # one bad message must not wedge the source
                        logger.exception("cannot classify message", extra={**ids, "message_id": msg.id})
                        item, reason = None, f"classify_error:{type(exc).__name__}"
                    if item:
                        items.append(item)
                    if reason:
                        skips.append((msg.id, reason))
                        logger.warning("message filtered", extra={**ids, "message_id": msg.id, "reason": reason})
                    newest = max(newest, msg.id)
                    if seen % CHUNK == 0:
                        await flush()
            except Exception:
                await flush()  # keep what was read; history is ascending, so no gap
                raise
            await flush()

            full = seen >= PAGE and cursor > start
            backlog = 0
            if full:
                latest = await self.src.client.get_messages(entity, limit=1)
                backlog = max(0, (latest[0].id if latest else cursor) - cursor)
                logger.info("catching up", extra={**ids, "backlog_estimate": backlog})
            await self._run(set_state, self.db, tenant.id, source, catching_up=int(full), backlog=backlog)
            if not full:
                return
