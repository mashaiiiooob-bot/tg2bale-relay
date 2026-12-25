"""SQLite persistence: job queue, cursors, dedup ledger, split/part state.

One connection guarded by an RLock; every multi-statement mutation runs in an
explicit BEGIN IMMEDIATE transaction. AsyncDB proxies calls to a worker thread.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from .models import Job

SCHEMA_VERSION = 3

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS cursors (
    tenant_id TEXT NOT NULL,
    source TEXT NOT NULL,
    last_id INTEGER NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (tenant_id, source)
);

CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL,
    source TEXT NOT NULL,
    source_message_id INTEGER NOT NULL,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending','processing','done','failed','parked')),
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL,
    next_run_at REAL NOT NULL,
    lease_until REAL,
    lease_owner TEXT,
    last_error TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    parked_at REAL,
    delivery_state TEXT,
    UNIQUE (tenant_id, source, source_message_id)
);
CREATE INDEX IF NOT EXISTS idx_jobs_claim ON jobs(status, next_run_at);
CREATE INDEX IF NOT EXISTS idx_jobs_order ON jobs(tenant_id, source, source_message_id, status);

CREATE TABLE IF NOT EXISTS media_hashes (
    tenant_id TEXT NOT NULL,
    destination TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    bale_message_id TEXT,
    created_at REAL NOT NULL,
    PRIMARY KEY (tenant_id, destination, sha256)
);

CREATE TABLE IF NOT EXISTS video_splits (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL UNIQUE REFERENCES jobs(id) ON DELETE CASCADE,
    split_uid TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    destination_chat_id TEXT NOT NULL,
    title TEXT,
    original_caption TEXT,
    total_parts INTEGER NOT NULL,
    split_mode TEXT NOT NULL,
    split_dir TEXT NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    completed_at REAL
);

CREATE TABLE IF NOT EXISTS video_parts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    split_id INTEGER NOT NULL REFERENCES video_splits(id) ON DELETE CASCADE,
    part_index INTEGER NOT NULL,
    filename TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    duration_seconds REAL,
    -- pending: never attempted | sending: attempt may have reached Bale (ambiguous)
    -- failed: attempt definitely did not deliver | done: delivered (or assumed, see note)
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending','sending','failed','done')),
    bale_message_id TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    attempt_id TEXT,
    last_error TEXT,
    note TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    UNIQUE (split_id, part_index)
);

CREATE TABLE IF NOT EXISTS routes (
    route_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    source TEXT NOT NULL,
    destination_chat_id TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    revision INTEGER NOT NULL DEFAULT 1,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    archived_at REAL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_routes_active_source
    ON routes(tenant_id, source) WHERE archived_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_routes_enabled ON routes(enabled, archived_at);

CREATE TABLE IF NOT EXISTS route_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    route_id TEXT NOT NULL,
    action TEXT NOT NULL,
    details TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS control_updates (
    update_id INTEGER PRIMARY KEY,
    processed_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS control_users (
    user_id TEXT PRIMARY KEY,
    private_chat_id TEXT NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS control_sessions (
    user_id TEXT PRIMARY KEY,
    stage TEXT NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}',
    expires_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS control_panel (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    level TEXT NOT NULL,
    tenant_id TEXT,
    source TEXT,
    source_message_id INTEGER,
    job_id INTEGER,
    code TEXT NOT NULL,
    detail TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_ts ON audit_events(ts);
"""


class Database:
    def __init__(self, path: Path | str) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(
            str(self.path), check_same_thread=False, isolation_level=None, timeout=30
        )
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.execute("PRAGMA busy_timeout=30000")
        # Keep FK definitions stable across the jobs-table rebuild (cannot be toggled inside a tx).
        self.conn.execute("PRAGMA legacy_alter_table=ON")
        with self._tx():
            self._migrate_locked()

    # ---- schema migrations -------------------------------------------
    def _meta_get(self, key: str) -> str | None:
        row = self.conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return None if row is None else str(row["value"])

    def _meta_set(self, key: str, value: str) -> None:
        self.conn.execute(
            "INSERT INTO meta(key,value) VALUES (?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )

    def _table_columns(self, table: str) -> set[str]:
        return {str(r["name"]) for r in self.conn.execute(f"PRAGMA table_info({table})").fetchall()}

    def _ensure_column(self, table: str, name: str, ddl: str) -> None:
        if name not in self._table_columns(table):
            self.conn.execute(f"ALTER TABLE {table} ADD COLUMN {ddl}")

    def _jobs_check_sql(self) -> str:
        row = self.conn.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='jobs'").fetchone()
        return str(row["sql"] if row else "" or "")

    def _migrate_locked(self) -> None:
        """Idempotent, additive schema migration. Preserves all existing rows/columns."""
        tables = {r[0] for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        cur_ver = 0
        if "meta" in tables:
            raw = self._meta_get("schema_version")
            if raw and raw.isdigit():
                cur_ver = int(raw)
        if "jobs" not in tables:
            for stmt in filter(None, (s.strip() for s in SCHEMA.split(";\n"))):
                self.conn.execute(stmt)
            self._meta_set("schema_version", str(SCHEMA_VERSION))
            tables = {r[0] for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            cur_ver = SCHEMA_VERSION

        # Additive columns and tables (safe for v1/v2/v3 databases).
        self._ensure_column("jobs", "route_id", "route_id TEXT")
        self._ensure_column("jobs", "destination_chat_id", "destination_chat_id TEXT")
        self._ensure_column("jobs", "parked_at", "parked_at REAL")
        self._ensure_column("jobs", "delivery_state", "delivery_state TEXT")
        if "video_parts" in tables:
            self._ensure_column("video_parts", "attempt_id", "attempt_id TEXT")
        self.conn.execute("""CREATE TABLE IF NOT EXISTS audit_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts REAL NOT NULL,
            level TEXT NOT NULL,
            tenant_id TEXT,
            source TEXT,
            source_message_id INTEGER,
            job_id INTEGER,
            code TEXT NOT NULL,
            detail TEXT NOT NULL
        )""")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_audit_ts ON audit_events(ts)")
        if cur_ver < 3 or "'parked'" not in self._jobs_check_sql():
            self._migrate_jobs_status_check_v3()
        self._meta_set("schema_version", str(SCHEMA_VERSION))

    def _migrate_jobs_status_check_v3(self) -> None:
        """SQLite cannot ALTER a CHECK constraint: rebuild jobs preserving all columns/indexes."""
        if "'parked'" in self._jobs_check_sql():
            return
        self.conn.execute("ALTER TABLE jobs RENAME TO jobs_old")
        old_cols = self._table_columns("jobs_old")
        self.conn.execute("""CREATE TABLE jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            tenant_id TEXT NOT NULL,
            source TEXT NOT NULL,
            source_message_id INTEGER NOT NULL,
            kind TEXT NOT NULL,
            payload TEXT NOT NULL DEFAULT '{}',
            status TEXT NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending','processing','done','failed','parked')),
            attempts INTEGER NOT NULL DEFAULT 0,
            max_attempts INTEGER NOT NULL,
            next_run_at REAL NOT NULL,
            lease_until REAL,
            lease_owner TEXT,
            last_error TEXT,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            parked_at REAL,
            delivery_state TEXT,
            route_id TEXT,
            destination_chat_id TEXT,
            UNIQUE (tenant_id, source, source_message_id)
        )""")
        copy_cols = [
            "id", "tenant_id", "source", "source_message_id", "kind", "payload", "status",
            "attempts", "max_attempts", "next_run_at", "lease_until", "lease_owner",
            "last_error", "created_at", "updated_at", "parked_at", "delivery_state",
            "route_id", "destination_chat_id",
        ]
        sel = [c if c in old_cols else f"NULL AS {c}" for c in copy_cols]
        self.conn.execute(
            f"INSERT INTO jobs({','.join(copy_cols)}) SELECT {','.join(sel)} FROM jobs_old"
        )
        self.conn.execute("DROP TABLE jobs_old")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_jobs_claim ON jobs(status, next_run_at)")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_jobs_order ON jobs(tenant_id, source, source_message_id, status)")

    def _migrate_jobs(self) -> None:
        """Compatibility wrapper for older callers."""
        with self._tx():
            self._migrate_locked()

    # ---- plumbing -----------------------------------------------------
    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                yield self.conn
            except BaseException:
                try:
                    self.conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            else:
                self.conn.execute("COMMIT")

    def _one(self, sql: str, args: tuple = ()) -> sqlite3.Row | None:
        with self._lock:
            return self.conn.execute(sql, args).fetchone()

    def _all(self, sql: str, args: tuple = ()) -> list[sqlite3.Row]:
        with self._lock:
            return self.conn.execute(sql, args).fetchall()

    def close(self) -> None:
        with self._lock:
            try:
                self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            except sqlite3.Error:
                pass
            self.conn.close()

    # ---- cursors & enqueue -------------------------------------------
    def get_cursor(self, tenant_id: str, source: str) -> int | None:
        row = self._one(
            "SELECT last_id FROM cursors WHERE tenant_id=? AND source=?", (tenant_id, source)
        )
        return int(row["last_id"]) if row else None

    def set_cursor(self, tenant_id: str, source: str, last_id: int) -> None:
        with self._tx() as c:
            self._upsert_cursor(c, tenant_id, source, last_id)

    @staticmethod
    def _upsert_cursor(c: sqlite3.Connection, tenant_id: str, source: str, last_id: int) -> None:
        c.execute(
            """INSERT INTO cursors(tenant_id, source, last_id, updated_at) VALUES (?,?,?,?)
               ON CONFLICT(tenant_id, source) DO UPDATE SET
                 last_id=MAX(last_id, excluded.last_id), updated_at=excluded.updated_at""",
            (tenant_id, source, last_id, time.time()),
        )

    def enqueue_batch(
        self,
        tenant_id: str,
        source: str,
        items: list[dict[str, Any]],
        new_cursor: int | None,
        max_attempts: int,
        route_id: str | None = None,
        destination_chat_id: str | None = None,
    ) -> int:
        """Insert jobs and advance the cursor in ONE transaction."""
        now = time.time()
        inserted = 0
        with self._tx() as c:
            for item in items:
                cur = c.execute(
                    """INSERT OR IGNORE INTO jobs(tenant_id, source, source_message_id, kind,
                       payload, max_attempts, next_run_at, created_at, updated_at, route_id, destination_chat_id)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        tenant_id,
                        source,
                        item["source_message_id"],
                        item["kind"],
                        json.dumps(item["payload"], ensure_ascii=False),
                        max_attempts,
                        now,
                        now,
                        now,
                        route_id,
                        destination_chat_id,
                    ),
                )
                inserted += cur.rowcount
            if new_cursor is not None:
                self._upsert_cursor(c, tenant_id, source, new_cursor)
        return inserted

    # ---- route management ---------------------------------------------
    def bootstrap_routes(self, route_specs: list[dict[str, str]]) -> int:
        """Import legacy tenant routes once. Never overwrite panel-managed routes."""
        now = time.time()
        inserted = 0
        with self._tx() as c:
            marker = c.execute("SELECT value FROM meta WHERE key='routes_bootstrap_v1'").fetchone()
            if marker:
                return 0
            for spec in route_specs:
                tenant_id = str(spec["tenant_id"])
                source = str(spec["source"]).strip()
                destination = str(spec["destination_chat_id"]).strip()
                exists = c.execute(
                    "SELECT 1 FROM routes WHERE tenant_id=? AND source=? AND archived_at IS NULL",
                    (tenant_id, source),
                ).fetchone()
                if exists:
                    continue
                route_id = uuid.uuid4().hex
                c.execute(
                    "INSERT INTO routes(route_id,tenant_id,source,destination_chat_id,enabled,revision,created_at,updated_at) "
                    "VALUES (?,?,?,?,1,1,?,?)",
                    (route_id, tenant_id, source, destination, now, now),
                )
                c.execute(
                    "INSERT INTO route_audit(route_id,action,details,created_at) VALUES (?,?,?,?)",
                    (route_id, "bootstrap", json.dumps({"source": source, "destination": destination}), now),
                )
                inserted += 1
            c.execute("INSERT INTO meta(key,value) VALUES ('routes_bootstrap_v1','1')")
        return inserted

    def list_routes(self, include_archived: bool = False) -> list[dict[str, Any]]:
        sql = "SELECT * FROM routes"
        if not include_archived:
            sql += " WHERE archived_at IS NULL"
        sql += " ORDER BY created_at, route_id"
        return [dict(row) for row in self._all(sql)]

    def active_routes(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self._all(
            "SELECT * FROM routes WHERE enabled=1 AND archived_at IS NULL ORDER BY tenant_id,source"
        )]

    def get_route(self, route_id: str) -> dict[str, Any] | None:
        row = self._one("SELECT * FROM routes WHERE route_id=? AND archived_at IS NULL", (route_id,))
        return dict(row) if row else None

    def add_route(self, tenant_id: str, source: str, destination_chat_id: str) -> dict[str, Any]:
        now = time.time()
        route_id = uuid.uuid4().hex
        with self._tx() as c:
            exists = c.execute(
                "SELECT 1 FROM routes WHERE tenant_id=? AND source=? AND archived_at IS NULL",
                (tenant_id, source),
            ).fetchone()
            if exists:
                raise ValueError("برای این منبع در این tenant یک مسیر فعال وجود دارد")
            c.execute(
                "INSERT INTO routes(route_id,tenant_id,source,destination_chat_id,enabled,revision,created_at,updated_at) "
                "VALUES (?,?,?,?,1,1,?,?)",
                (route_id, tenant_id, source, destination_chat_id, now, now),
            )
            c.execute(
                "INSERT INTO route_audit(route_id,action,details,created_at) VALUES (?,?,?,?)",
                (route_id, "create", json.dumps({"source": source, "destination": destination_chat_id}), now),
            )
        return self.get_route(route_id) or {}

    def set_route_enabled(self, route_id: str, enabled: bool) -> dict[str, Any] | None:
        now = time.time()
        with self._tx() as c:
            row = c.execute("SELECT * FROM routes WHERE route_id=? AND archived_at IS NULL", (route_id,)).fetchone()
            if row is None:
                return None
            c.execute(
                "UPDATE routes SET enabled=?,revision=revision+1,updated_at=? WHERE route_id=?",
                (1 if enabled else 0, now, route_id),
            )
            c.execute(
                "INSERT INTO route_audit(route_id,action,details,created_at) VALUES (?,?,?,?)",
                (route_id, "enable" if enabled else "pause", "{}", now),
            )
        return self.get_route(route_id)

    def update_route(self, route_id: str, *, source: str | None = None,
                     destination_chat_id: str | None = None) -> dict[str, Any] | None:
        if source is None and destination_chat_id is None:
            return self.get_route(route_id)
        now = time.time()
        with self._tx() as c:
            row = c.execute("SELECT * FROM routes WHERE route_id=? AND archived_at IS NULL", (route_id,)).fetchone()
            if row is None:
                return None
            new_source = source if source is not None else row["source"]
            new_dest = destination_chat_id if destination_chat_id is not None else row["destination_chat_id"]
            conflict = c.execute(
                "SELECT 1 FROM routes WHERE tenant_id=? AND source=? AND route_id!=? AND archived_at IS NULL",
                (row["tenant_id"], new_source, route_id),
            ).fetchone()
            if conflict:
                raise ValueError("این منبع از قبل در مسیر فعال دیگری ثبت شده است")
            c.execute(
                "UPDATE routes SET source=?,destination_chat_id=?,revision=revision+1,updated_at=? WHERE route_id=?",
                (new_source, new_dest, now, route_id),
            )
            c.execute(
                "INSERT INTO route_audit(route_id,action,details,created_at) VALUES (?,?,?,?)",
                (route_id, "update", json.dumps({"source": new_source, "destination": new_dest}), now),
            )
        return self.get_route(route_id)

    def archive_route(self, route_id: str) -> bool:
        now = time.time()
        with self._tx() as c:
            cur = c.execute(
                "UPDATE routes SET enabled=0,archived_at=?,revision=revision+1,updated_at=? "
                "WHERE route_id=? AND archived_at IS NULL",
                (now, now, route_id),
            )
            if cur.rowcount:
                c.execute(
                    "INSERT INTO route_audit(route_id,action,details,created_at) VALUES (?,?,?,?)",
                    (route_id, "archive", "{}", now),
                )
            return bool(cur.rowcount)

    def get_control_offset(self) -> int:
        row = self._one("SELECT value FROM meta WHERE key='bale_control_offset'")
        return int(row["value"]) if row else 0

    def mark_control_update(self, update_id: int) -> None:
        now = time.time()
        with self._tx() as c:
            c.execute("INSERT OR IGNORE INTO control_updates(update_id,processed_at) VALUES (?,?)", (update_id, now))
            c.execute(
                "INSERT INTO meta(key,value) VALUES ('bale_control_offset',?) "
                "ON CONFLICT(key) DO UPDATE SET value=MAX(CAST(value AS INTEGER),CAST(excluded.value AS INTEGER))",
                (str(update_id + 1),),
            )

    def is_control_update_processed(self, update_id: int) -> bool:
        return self._one("SELECT 1 FROM control_updates WHERE update_id=?", (update_id,)) is not None

    def save_control_user(self, user_id: str, private_chat_id: str) -> None:
        with self._tx() as c:
            c.execute(
                "INSERT INTO control_users(user_id,private_chat_id,updated_at) VALUES (?,?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET private_chat_id=excluded.private_chat_id,updated_at=excluded.updated_at",
                (user_id, private_chat_id, time.time()),
            )

    def get_control_user_chat(self, user_id: str) -> str | None:
        row = self._one("SELECT private_chat_id FROM control_users WHERE user_id=?", (user_id,))
        return str(row["private_chat_id"]) if row else None

    def save_control_session(self, user_id: str, stage: str, payload: dict[str, Any], ttl: int = 1800) -> None:
        now = time.time()
        with self._tx() as c:
            c.execute(
                "INSERT INTO control_sessions(user_id,stage,payload,expires_at,updated_at) VALUES (?,?,?,?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET stage=excluded.stage,payload=excluded.payload,"
                "expires_at=excluded.expires_at,updated_at=excluded.updated_at",
                (user_id, stage, json.dumps(payload, ensure_ascii=False), now + ttl, now),
            )

    def get_control_session(self, user_id: str) -> dict[str, Any] | None:
        row = self._one("SELECT * FROM control_sessions WHERE user_id=?", (user_id,))
        if row is None:
            return None
        if float(row["expires_at"]) < time.time():
            self.clear_control_session(user_id)
            return None
        return {"stage": row["stage"], "payload": json.loads(row["payload"] or "{}")}

    def clear_control_session(self, user_id: str) -> None:
        with self._tx() as c:
            c.execute("DELETE FROM control_sessions WHERE user_id=?", (user_id,))

    def set_panel_message(self, message_id: str) -> None:
        with self._tx() as c:
            c.execute(
                "INSERT INTO control_panel(key,value) VALUES ('message_id',?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (str(message_id),)
            )

    def get_panel_message(self) -> str | None:
        row = self._one("SELECT value FROM control_panel WHERE key='message_id'")
        return str(row["value"]) if row else None

    # ---- claiming & lifecycle ----------------------------------------
    def claim_job(self, owner: str, lease_seconds: float) -> Job | None:
        """Atomically claim the oldest runnable job.

        Per (tenant, source) ordering: a job is runnable only if no EARLIER
        message from the same source is still pending or processing. Parked
        poison jobs are ignored so they cannot block later messages forever.
        """
        now = time.time()
        with self._tx() as c:
            row = c.execute(
                """SELECT j.* FROM jobs j
                   WHERE j.status='pending' AND j.next_run_at <= ?
                     AND NOT EXISTS (
                       SELECT 1 FROM jobs p
                       WHERE p.tenant_id=j.tenant_id AND p.source=j.source
                         AND p.source_message_id < j.source_message_id
                         AND p.status IN ('pending','processing'))
                   ORDER BY j.id LIMIT 1""",
                (now,),
            ).fetchone()
            if row is None:
                return None
            c.execute(
                """UPDATE jobs SET status='processing', attempts=attempts+1, lease_owner=?,
                   lease_until=?, updated_at=? WHERE id=?""",
                (owner, now + lease_seconds, now, row["id"]),
            )
            row = c.execute("SELECT * FROM jobs WHERE id=?", (row["id"],)).fetchone()
        return Job.from_row(row)

    def park_job(self, job_id: int, error: str) -> None:
        """Park a poison job: operator-visible dead letter that does not block its source."""
        now = time.time()
        with self._tx() as c:
            c.execute(
                """UPDATE jobs SET status='parked', last_error=?, parked_at=?, lease_until=NULL,
                   lease_owner=NULL, updated_at=? WHERE id=?""",
                (error[:2000], now, now, job_id),
            )

    def complete_job(self, job_id: int) -> None:
        self._finish(job_id, "done", None)

    def fail_job(self, job_id: int, error: str) -> None:
        self._finish(job_id, "failed", error)

    def _finish(self, job_id: int, status: str, error: str | None) -> None:
        with self._tx() as c:
            c.execute(
                """UPDATE jobs SET status=?, last_error=COALESCE(?, last_error), lease_until=NULL,
                   lease_owner=NULL, updated_at=? WHERE id=?""",
                (status, error[:2000] if error else None, time.time(), job_id),
            )

    def retry_job(self, job_id: int, error: str, delay: float) -> str:
        """Schedule a retry, or mark failed when attempts are exhausted. Returns new status."""
        now = time.time()
        with self._tx() as c:
            row = c.execute("SELECT attempts, max_attempts FROM jobs WHERE id=?", (job_id,)).fetchone()
            if row is None:
                return "missing"
            status = "failed" if row["attempts"] >= row["max_attempts"] else "pending"
            c.execute(
                """UPDATE jobs SET status=?, next_run_at=?, last_error=?, lease_until=NULL,
                   lease_owner=NULL, updated_at=? WHERE id=?""",
                (status, now + delay, error[:2000], now, job_id),
            )
        return status

    def release_job(self, job_id: int) -> None:
        """Give a job back after cancellation without consuming an attempt."""
        with self._tx() as c:
            c.execute(
                """UPDATE jobs SET status='pending', attempts=MAX(attempts-1,0), lease_until=NULL,
                   lease_owner=NULL, next_run_at=?, updated_at=? WHERE id=? AND status='processing'""",
                (time.time(), time.time(), job_id),
            )

    def recover_expired(self) -> int:
        now = time.time()
        with self._tx() as c:
            cur = c.execute(
                """UPDATE jobs SET status='pending', lease_until=NULL, lease_owner=NULL,
                   next_run_at=?, updated_at=? WHERE status='processing' AND lease_until < ?""",
                (now, now, now),
            )
            return cur.rowcount

    def recover_all_processing(self) -> int:
        """Startup recovery. Safe only because exactly one relay process owns the DB."""
        now = time.time()
        with self._tx() as c:
            cur = c.execute(
                """UPDATE jobs SET status='pending', lease_until=NULL, lease_owner=NULL,
                   next_run_at=?, updated_at=? WHERE status='processing'""",
                (now, now),
            )
            return cur.rowcount

    def update_payload(self, job_id: int, patch: dict[str, Any]) -> None:
        with self._tx() as c:
            row = c.execute("SELECT payload FROM jobs WHERE id=?", (job_id,)).fetchone()
            if row is None:
                return
            data = json.loads(row["payload"] or "{}")
            data.update(patch)
            c.execute(
                "UPDATE jobs SET payload=?, updated_at=? WHERE id=?",
                (json.dumps(data, ensure_ascii=False), time.time(), job_id),
            )

    def requeue_failed(
        self, tenant_id: str | None = None, source: str | None = None
    ) -> int:
        now = time.time()
        with self._tx() as c:
            sql = "UPDATE jobs SET status='pending', attempts=0, next_run_at=?, updated_at=? WHERE status='failed'"
            args: tuple = (now, now)
            if tenant_id:
                sql += " AND tenant_id=?"
                args += (tenant_id,)
            if source:
                sql += " AND source=?"
                args += (source,)
            return c.execute(sql, args).rowcount

    def requeue_parked(self, tenant_id: str | None = None) -> int:
        now = time.time()
        with self._tx() as c:
            sql = "UPDATE jobs SET status='pending', attempts=0, parked_at=NULL, next_run_at=?, updated_at=? WHERE status='parked'"
            args: tuple = (now, now)
            if tenant_id:
                sql += " AND tenant_id=?"
                args += (tenant_id,)
            return c.execute(sql, args).rowcount

    def add_audit(
        self, *, level: str, code: str, detail: str,
        tenant_id: str | None = None, source: str | None = None,
        source_message_id: int | None = None, job_id: int | None = None,
    ) -> None:
        with self._tx() as c:
            c.execute(
                "INSERT INTO audit_events(ts,level,tenant_id,source,source_message_id,job_id,code,detail) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (time.time(), level, tenant_id, source, source_message_id, job_id, code, detail[:4000]),
            )

    def recent_audit(self, limit: int = 20) -> list[dict[str, Any]]:
        rows = self._all(
            "SELECT ts,level,tenant_id,source,source_message_id,job_id,code,detail "
            "FROM audit_events ORDER BY id DESC LIMIT ?", (limit,)
        )
        return [dict(r) for r in rows]

    def status_counts(self) -> dict[str, int]:
        rows = self._all("SELECT status, COUNT(*) AS n FROM jobs GROUP BY status")
        out = {"pending": 0, "processing": 0, "done": 0, "failed": 0, "parked": 0}
        out.update({r["status"]: int(r["n"]) for r in rows})
        return out

    def active_job_ids(self) -> set[int]:
        rows = self._all("SELECT id FROM jobs WHERE status IN ('pending','processing')")
        return {int(r["id"]) for r in rows}

    def get_job(self, job_id: int) -> Job | None:
        row = self._one("SELECT * FROM jobs WHERE id=?", (job_id,))
        return Job.from_row(row) if row else None

    def job_row(self, job_id: int) -> sqlite3.Row | None:
        return self._one("SELECT * FROM jobs WHERE id=?", (job_id,))

    def next_due_in(self) -> float | None:
        row = self._one("SELECT MIN(next_run_at) AS t FROM jobs WHERE status='pending'")
        return None if row is None or row["t"] is None else max(0.0, row["t"] - time.time())

    # ---- dedup ledger -------------------------------------------------
    def get_media_hash(
        self, tenant_id: str, destination: str, sha256: str, *, within_seconds: float | None = None
    ) -> str | None:
        sql = "SELECT COALESCE(bale_message_id,'') AS m FROM media_hashes WHERE tenant_id=? AND destination=? AND sha256=?"
        args: tuple = (tenant_id, destination, sha256)
        if within_seconds is not None:
            sql += " AND created_at >= ?"
            args += (time.time() - within_seconds,)
        row = self._one(sql, args)
        return None if row is None else row["m"]

    def store_media_hash(self, tenant_id: str, destination: str, sha256: str, message_id: str | None) -> None:
        with self._tx() as c:
            c.execute(
                "INSERT OR REPLACE INTO media_hashes VALUES (?,?,?,?,?)",
                (tenant_id, destination, sha256, message_id, time.time()),
            )

    # ---- video splits -------------------------------------------------
    def create_split(
        self,
        *,
        job_id: int,
        tenant_id: str,
        destination_chat_id: str,
        title: str,
        original_caption: str,
        split_mode: str,
        split_dir: str,
        parts: list[dict[str, Any]],
    ) -> int:
        now = time.time()
        with self._tx() as c:
            cur = c.execute(
                """INSERT INTO video_splits(job_id, split_uid, tenant_id, destination_chat_id, title,
                   original_caption, total_parts, split_mode, split_dir, created_at, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    job_id, uuid.uuid4().hex, tenant_id, destination_chat_id, title,
                    original_caption, len(parts), split_mode, split_dir, now, now,
                ),
            )
            split_id = int(cur.lastrowid)
            for index, part in enumerate(parts):
                c.execute(
                    """INSERT INTO video_parts(split_id, part_index, filename, size_bytes, sha256,
                       duration_seconds, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?)""",
                    (
                        split_id, index, part["filename"], int(part["size_bytes"]),
                        part["sha256"], part.get("duration_seconds"), now, now,
                    ),
                )
        return split_id

    def get_split_by_job(self, job_id: int) -> sqlite3.Row | None:
        return self._one("SELECT * FROM video_splits WHERE job_id=?", (job_id,))

    def get_split(self, split_id: int) -> sqlite3.Row | None:
        return self._one("SELECT * FROM video_splits WHERE id=?", (split_id,))

    def get_parts(self, split_id: int) -> list[sqlite3.Row]:
        return self._all("SELECT * FROM video_parts WHERE split_id=? ORDER BY part_index", (split_id,))

    def _part_update(self, part_id: int, sql_set: str, args: tuple) -> None:
        with self._tx() as c:
            c.execute(
                f"UPDATE video_parts SET {sql_set}, updated_at=? WHERE id=?",
                args + (time.time(), part_id),
            )

    def mark_part_sending(self, part_id: int) -> None:
        self._part_update(part_id, "status='sending', attempts=attempts+1", ())

    def mark_part_done(self, part_id: int, message_id: str | None, note: str | None = None) -> None:
        self._part_update(part_id, "status='done', bale_message_id=?, note=?", (message_id, note))

    def mark_part_failed(self, part_id: int, error: str, *, ambiguous: bool) -> None:
        """ambiguous=True keeps status 'sending' (request may have reached Bale)."""
        status = "sending" if ambiguous else "failed"
        self._part_update(part_id, "status=?, last_error=?", (status, error[:1000]))

    def complete_split(self, split_id: int) -> None:
        with self._tx() as c:
            left = c.execute(
                "SELECT COUNT(*) AS n FROM video_parts WHERE split_id=? AND status!='done'", (split_id,)
            ).fetchone()["n"]
            if left:
                raise RuntimeError(f"split {split_id} has {left} undelivered part(s)")
            c.execute(
                "UPDATE video_splits SET completed_at=?, updated_at=? WHERE id=?",
                (time.time(), time.time(), split_id),
            )

    def delete_split(self, split_id: int) -> None:
        with self._tx() as c:
            c.execute("DELETE FROM video_splits WHERE id=?", (split_id,))  # parts cascade

    # ---- maintenance --------------------------------------------------
    def purge(self, retention_days: int) -> int:
        cutoff = time.time() - retention_days * 86400
        with self._tx() as c:
            n = c.execute(
                # failed jobs are undelivered messages: keep them so /retry can still send them
                "DELETE FROM jobs WHERE status='done' AND updated_at < ?", (cutoff,)
            ).rowcount
            c.execute("DELETE FROM media_hashes WHERE created_at < ?", (time.time() - 90 * 86400,))
            c.execute("DELETE FROM audit_events WHERE ts < ?", (time.time() - max(retention_days, 30) * 86400,))
        return n

    def integrity_check(self) -> str:
        return str(self._one("PRAGMA integrity_check")[0])

    def snapshot_to(self, out_path: Path | str) -> None:
        """Consistent copy using SQLite's online backup API (safe while in use)."""
        out = Path(out_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        if out.exists():
            out.unlink()
        dest = sqlite3.connect(str(out))
        try:
            with self._lock:
                self.conn.backup(dest)
        finally:
            dest.close()


class AsyncDB:
    """Runs every Database method in a worker thread so the event loop never blocks."""

    def __init__(self, db: Database) -> None:
        self._db = db

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._db, name)
        if not callable(attr):
            return attr

        async def call(*args: Any, **kwargs: Any) -> Any:
            return await asyncio.to_thread(attr, *args, **kwargs)

        return call
