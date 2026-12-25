"""Reliable multi-source ingestion.

Invariant: a source cursor only advances in the same SQLite transaction that records
every message up to it, either as a job or in the ``ingest_skips`` ledger.
Albums (``grouped_id``) are buffered without advancing the cursor past their first
member, so a crash/restart never delivers a partial album or loses a member.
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
                 cursor: int, max_attempts: int, route_id: str, destination: str) -> tuple[int, int]:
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
                 json.dumps(item["payload"], ensure_ascii=False), max_attempts, now, now, now,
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
    """Jobs that ran out of retries (e.g. a long outage) get one more attempt each hour, for 7 days.

    Parked poison jobs are never requeued by maintenance; only an operator can revive them.
    """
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
             (SELECT COUNT(*) FROM jobs j WHERE j.tenant_id=r.tenant_id AND j.source=r.source
                AND j.status='parked') AS parked,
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
                 f" | parked: {r.get('parked') or 0}"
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
        # Active album buffers: (tenant_id, source, grouped_id) -> buffer
        self.albums: dict[tuple[str, str, str], dict[str, Any]] = {}

    @property
    def db(self) -> Any:
        return self.src.db._db

    async def _run(self, fn: Callable, *args: Any, **kwargs: Any) -> Any:
        return await asyncio.to_thread(fn, *args, **kwargs)

    async def poll_once(self) -> int:
        client = self.src.client
        if hasattr(client, "is_connected") and not client.is_connected():
            logger.warning("telegram disconnected; reconnecting")
            await asyncio.wait_for(client.connect(), timeout=self.src.settings.telegram_call_timeout)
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
        # Do NOT flush buffered albums on shutdown: leaving the cursor before the album
        # lets the next run re-read it in full and deliver a complete album.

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
        timeout = self.src.settings.telegram_call_timeout
        if backfill:
            latest = await asyncio.wait_for(
                self.src.client.get_messages(entity, limit=1), timeout=timeout
            )
            return max(0, (latest[0].id if latest else 0) - backfill)
        # last message posted BEFORE the route existed: nothing sent after adding it is missed
        created = datetime.fromtimestamp(route["created_at"], tz=timezone.utc)
        before = await asyncio.wait_for(
            self.src.client.get_messages(entity, limit=1, offset_date=created), timeout=timeout
        )
        return before[0].id if before else 0

    def _decide(self, msg: Any, tenant: Any) -> tuple[dict[str, Any] | None, str | None]:
        """(job item or None, skip reason or None).

        Unsupported and aged-out messages become auditable UNSUPPORTED jobs (and skip
        ledger entries) instead of being silently discarded while the cursor advances.
        """
        def job(kind: str, payload: dict[str, Any]) -> dict[str, Any]:
            return {"source_message_id": msg.id, "kind": kind, "payload": payload}

        def audit(reason: str, text: str = "") -> dict[str, Any]:
            return job("unsupported", {
                "reason": reason, "text": text[:200],
                "source_message_id": msg.id,
                "message_date": getattr(msg, "date", None).timestamp() if getattr(msg, "date", None) is not None else None,
            })

        max_age = self.src.settings.max_message_age_hours * 3600
        text = (getattr(msg, "raw_text", None) or "").strip()
        if max_age and getattr(msg, "date", None) is not None and time.time() - msg.date.timestamp() > max_age:
            reason = "older_than_MAX_MESSAGE_AGE_HOURS"
            return audit(reason, text), reason
        classified = self.classify(msg)
        if classified is not None:
            kind, payload = classified
            if kind.value == "unsupported":
                reason = str(payload.get("reason") or "unsupported")
                return audit(reason, text), reason
            return job(kind.value, payload), None
        if getattr(msg, "action", None) is not None:
            return None, "service_message"
        if text:  # link previews and other non-file media: deliver the text
            return job("text", {"text": text}), None
        media = getattr(msg, "media", None)
        if media is None:
            return None, "empty_message"
        reason = "sticker" if getattr(msg, "sticker", None) is not None else (
            "poll" if getattr(msg, "poll", None) is not None else f"unsupported:{type(media).__name__}"
        )
        return audit(reason, text), reason

    def _dump_album(self, key: tuple[str, str, str], items: list[dict[str, Any]],
                    skips: list[tuple[int, str]]) -> int:
        """Convert a matured album buffer into one ALBUM job + skip ledger entries."""
        buf = self.albums.pop(key, None)
        if buf is None:
            return 0
        members = sorted(buf["items"], key=lambda x: int(x["source_message_id"]))
        known_skips = {mid for mid, _ in skips}
        for mid, reason in buf["skips"]:
            if mid not in known_skips:
                skips.append((mid, reason))
                known_skips.add(mid)
        if not members:
            return int(buf.get("last_id") or 0)
        first_id = int(members[0]["source_message_id"])
        specs = [it["payload"]["media"] for it in members if isinstance(it.get("payload"), dict) and it["payload"].get("media")]
        caption = next((s.get("caption", "") for s in specs if s.get("caption")), "")
        payload = {
            "grouped_id": key[2],
            "items": specs,
            "caption": caption,
            "source_message_ids": [int(it["source_message_id"]) for it in members],
        }
        items.append({"source_message_id": first_id, "kind": "album", "payload": payload})
        for mid in payload["source_message_ids"][1:]:
            if mid not in known_skips:
                skips.append((mid, "album_member"))
                known_skips.add(mid)
        logger.info("buffered album %s as ALBUM job source_message_id=%s (%d items)",
                    key[2], first_id, len(specs))
        return int(max(payload["source_message_ids"]))

    async def _flush(self, ids: dict[str, Any], items: list[dict[str, Any]],
                     skips: list[tuple[int, str]], cursor: int, target: int) -> int:
        """Commit items/skips up to target atomically, retaining any later ones."""
        if target <= cursor:
            return cursor
        commit_items = [i for i in items if int(i["source_message_id"]) <= target]
        commit_skips = [(mid, r) for mid, r in skips if mid <= target]
        inserted, duplicates = await self._run(
            commit_batch, self.db, ids["tenant_id"], ids["source"], commit_items, commit_skips,
            target, self.src.settings.max_attempts, str(ids["route_id"]), str(ids["destination_chat_id"]),
        )
        self.inserted += inserted
        logger.info("batch committed", extra={
            **ids, "cursor_before": cursor, "cursor_after": target,
            "discovered": len(commit_items) + len(commit_skips),
            "jobs_inserted": inserted, "duplicates": duplicates,
            "filtered": len(commit_skips),
            "accepted_ids": [i["source_message_id"] for i in commit_items],
            "filtered_ids": commit_skips,
        })
        items[:] = [i for i in items if int(i["source_message_id"]) > target]
        skips[:] = [(mid, r) for mid, r in skips if mid > target]
        return target

    async def _poll(self, tenant: Any, route: dict[str, Any], ids: dict[str, Any]) -> None:
        source = ids["source"]
        scope = (tenant.id, source)
        entity = await self.src._entity(source)
        cursor = await self.src.db.get_cursor(tenant.id, source)
        if cursor is None:
            cursor = await self._baseline(entity, route)
            await self.src.db.set_cursor(tenant.id, source, cursor)
            logger.info("cursor initialised", extra={**ids, "cursor": cursor})

        buffer_seconds = self.src.settings.album_buffer_seconds
        items: list[dict[str, Any]] = []
        skips: list[tuple[int, str]] = []

        # Commit any album buffers whose debounce window has matured.
        matured = sorted(
            (key for key in self.albums if key[:2] == scope and self.albums[key]["deadline"] <= time.monotonic()),
            key=lambda k: self.albums[k]["last_id"],
        )
        for key in matured:
            last = self._dump_album(key, items, skips)
            if last > cursor:
                cursor = await self._flush(ids, items, skips, cursor, last)

        for _page in range(MAX_PAGES):
            start, seen = cursor, 0
            newest = cursor
            pending_album = False

            try:
                async for msg in self.src.client.iter_messages(entity, min_id=cursor, reverse=True, limit=PAGE):
                    seen += 1
                    try:
                        item, reason = self._decide(msg, tenant)
                    except Exception as exc:  # one bad message must not wedge the source
                        logger.exception("cannot classify message", extra={**ids, "message_id": msg.id})
                        item, reason = None, f"classify_error:{type(exc).__name__}"
                    gid = getattr(msg, "grouped_id", None)
                    if gid is not None:
                        key = (*scope, str(gid))
                        buf = self.albums.get(key)
                        if buf is None:
                            buf = {
                                "items": [], "skips": [], "first_id": int(msg.id),
                                "last_id": int(msg.id),
                                "deadline": time.monotonic() + buffer_seconds,
                            }
                            self.albums[key] = buf
                        if item is not None:
                            buf["items"].append(item)
                        if reason:
                            buf["skips"].append((int(msg.id), reason))
                        buf["last_id"] = max(buf["last_id"], int(msg.id))
                        newest = max(newest, int(msg.id))
                        if buffer_seconds <= 0:
                            last = self._dump_album(key, items, skips)
                            cursor = await self._flush(ids, items, skips, cursor, max(newest, last))
                        else:
                            # Hold the cursor before this album until the buffer matures:
                            # no partial album can be committed, and restart re-reads it in full.
                            pending_album = True
                            break
                        continue
                    if item:
                        items.append(item)
                    if reason:
                        skips.append((int(msg.id), reason))
                    newest = max(newest, int(msg.id))
                    if seen % CHUNK == 0:
                        cursor = await self._flush(ids, items, skips, cursor, newest)
            except Exception:
                if not pending_album:
                    cursor = await self._flush(ids, items, skips, cursor, newest)
                raise

            first_buffered = min(
                (b["first_id"] for k, b in self.albums.items() if k[:2] == scope),
                default=None,
            )
            target = min(newest, first_buffered - 1) if first_buffered is not None else newest
            cursor = await self._flush(ids, items, skips, cursor, target)

            full = seen >= PAGE and cursor > start
            backlog = 0
            if full:
                latest = await asyncio.wait_for(
                    self.src.client.get_messages(entity, limit=1),
                    timeout=self.src.settings.telegram_call_timeout,
                )
                backlog = max(0, (latest[0].id if latest else cursor) - cursor)
                logger.info("catching up", extra={**ids, "backlog_estimate": backlog})
            await self._run(set_state, self.db, tenant.id, source, catching_up=int(full), backlog=backlog)
            if not full:
                return
