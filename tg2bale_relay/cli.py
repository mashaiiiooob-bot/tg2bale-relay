from __future__ import annotations

import argparse
import asyncio
import dataclasses
import json
import os
import shutil
import sqlite3
import sys
import tarfile
import tempfile
from pathlib import Path

from . import __version__
from .bale import BaleClient
from .config import Settings, load_tenants
from .db import Database
from .errors import ConfigError, RelayError
from .ingest import report as source_report
from .logging_setup import configure_logging, register_secret
from .video_split import probe_video

DB_NAME = "relay.sqlite3"


def _settings() -> Settings:
    s = Settings.from_env()
    configure_logging(s.log_level, s.log_json)
    register_secret(s.tg_session)
    register_secret(s.tg_api_hash)
    register_secret(s.health_token)
    return s


def cmd_run(args: argparse.Namespace) -> int:
    from .service import run_service
    from .telegram_source import TelegramSource

    s = _settings()
    tenants = load_tenants(s)
    s.require_telegram()
    if s.video_split_enabled and not (shutil.which("ffmpeg") and shutil.which("ffprobe")):
        raise ConfigError("VIDEO_SPLIT_ENABLED=true but ffmpeg/ffprobe are not on PATH")
    if args.run_seconds is not None:
        s = dataclasses.replace(s, run_seconds=args.run_seconds)
    return asyncio.run(run_service(s, tenants, lambda adb: TelegramSource(s, adb, tenants)))


def cmd_check_config(args: argparse.Namespace) -> int:
    s = _settings()
    tenants = load_tenants(s)
    report = {
        "version": __version__,
        "tenants": [
            {
                "id": t.id,
                "sources": len(t.sources),
                "destination": t.bale.chat_id,
                "limits": {"photo": t.bale.photo_max_bytes, "video": t.bale.video_max_bytes, "file": t.bale.file_max_bytes},
            }
            for t in tenants
        ],
        "ffmpeg": shutil.which("ffmpeg") is not None,
        "ffprobe": shutil.which("ffprobe") is not None,
        "video_split": {"enabled": s.video_split_enabled, "mode": s.video_split_mode, "target_bytes": s.video_split_target_bytes},
        "telegram_credentials_present": bool(s.tg_api_id and s.tg_api_hash and s.tg_session),
        "run_seconds": s.run_seconds,
        "bale_control_panel_enabled": s.bale_control_enabled,
    }
    print(json.dumps(report, indent=2))
    problems = []
    if s.video_split_enabled and not (report["ffmpeg"] and report["ffprobe"]):
        problems.append("ffmpeg/ffprobe missing while VIDEO_SPLIT_ENABLED=true")
    if not report["telegram_credentials_present"] and not args.allow_missing_telegram:
        problems.append("Telegram credentials incomplete (TG_API_ID, TG_API_HASH, TG_SESSION)")
    for p in problems:
        print("ERROR:", p, file=sys.stderr)
    return 1 if problems else 0


def cmd_status(args: argparse.Namespace) -> int:
    s = _settings()
    if not s.db_path.exists():
        print(json.dumps({"database": "absent"}))
        return 0
    db = Database(s.db_path)
    try:
        failed = db._all(
            "SELECT id, tenant_id, source, source_message_id, attempts, substr(last_error,1,160) AS err "
            "FROM jobs WHERE status='failed' ORDER BY id DESC LIMIT 10"
        )
        parked = db._all(
            "SELECT id, tenant_id, source, source_message_id, attempts, substr(last_error,1,160) AS err "
            "FROM jobs WHERE status='parked' ORDER BY id DESC LIMIT 10"
        )
        print(json.dumps({
            "jobs": db.status_counts(),
            "recent_failed": [dict(r) for r in failed],
            "recent_parked": [dict(r) for r in parked],
            "recent_audit": db.recent_audit(20),
            "sources": source_report(db),
            "integrity": db.integrity_check(),
        }, indent=2))
    finally:
        db.close()
    return 0


def cmd_retry_failed(args: argparse.Namespace) -> int:
    s = _settings()
    db = Database(s.db_path)
    try:
        n = db.requeue_failed(args.tenant)
        n += db.requeue_parked(args.tenant) if getattr(args, "include_parked", False) else 0
        print(f"requeued {n} job(s)")
    finally:
        db.close()
    return 0


def _safe_member(name: str) -> bool:
    p = Path(name)
    return not p.is_absolute() and ".." not in p.parts


def cmd_snapshot(args: argparse.Namespace) -> int:
    s = _settings()
    if not s.db_path.exists():
        print("no database to snapshot", file=sys.stderr)
        return 1
    db = Database(s.db_path)
    try:
        with tempfile.TemporaryDirectory() as tmp:
            snap = Path(tmp) / DB_NAME
            db.snapshot_to(snap)
            check = sqlite3.connect(str(snap))
            try:
                ok = check.execute("PRAGMA integrity_check").fetchone()[0]
            finally:
                check.close()
            if ok != "ok":
                print(f"snapshot failed integrity_check: {ok}", file=sys.stderr)
                return 1
            out = Path(args.out)
            out.parent.mkdir(parents=True, exist_ok=True)
            with tarfile.open(out, "w:gz") as tar:
                tar.add(snap, arcname=DB_NAME)
                if s.journal_dir.exists():
                    tar.add(s.journal_dir, arcname="upload_journal")
    finally:
        db.close()
    return 0


def cmd_restore(args: argparse.Namespace) -> int:
    s = _settings()
    if s.db_path.exists() and not args.force:
        print("database already exists; use --force to overwrite", file=sys.stderr)
        return 1
    with tempfile.TemporaryDirectory() as tmp, tarfile.open(args.input, "r:gz") as tar:
        members = tar.getmembers()
        if not all(_safe_member(m.name) and (m.isfile() or m.isdir()) for m in members):
            print("archive contains unsafe members", file=sys.stderr)
            return 1
        tar.extractall(tmp, members=members, filter="data")
        snap = Path(tmp) / DB_NAME
        if not snap.is_file():
            print("archive has no database", file=sys.stderr)
            return 1
        conn = sqlite3.connect(str(snap))
        try:
            ok = conn.execute("PRAGMA integrity_check").fetchone()[0]
        finally:
            conn.close()
        if ok != "ok":
            print(f"restored database failed integrity_check: {ok}", file=sys.stderr)
            return 1
        s.data_dir.mkdir(parents=True, exist_ok=True)
        for suffix in ("", "-wal", "-shm"):
            Path(str(s.db_path) + suffix).unlink(missing_ok=True)
        shutil.move(str(snap), str(s.db_path))
        shutil.rmtree(s.journal_dir, ignore_errors=True)
        if (Path(tmp) / "upload_journal").is_dir():
            shutil.move(str(Path(tmp) / "upload_journal"), str(s.journal_dir))
    print("state restored")
    return 0


def cmd_probe(args: argparse.Namespace) -> int:
    info = asyncio.run(probe_video(Path(args.file)))
    print(json.dumps(info.__dict__, indent=2, default=str))
    return 0


def cmd_smoke_bale(args: argparse.Namespace) -> int:
    s = _settings()
    tenant = next((t for t in load_tenants(s) if t.id == args.tenant), None)
    if tenant is None:
        raise ConfigError(f"unknown tenant {args.tenant!r}")
    client = BaleClient(tenant.bale)
    asyncio.run(client.get_me())
    print("getMe: OK")
    if args.send:
        asyncio.run(client.send_message(tenant.bale.chat_id, "tg2bale-relay smoke test"))
        print("sendMessage: OK")
    return 0


def cmd_generate_session(args: argparse.Namespace) -> int:
    try:
        from telethon import TelegramClient
        from telethon.sessions import StringSession
    except ImportError:
        print("Telethon is not installed", file=sys.stderr)
        return 1
    import getpass
    api_id = int(input("TG_API_ID: ").strip())
    api_hash = getpass.getpass("TG_API_HASH (hidden): ").strip()

    async def go() -> str:
        async with TelegramClient(StringSession(), api_id, api_hash) as client:
            return client.session.save()

    session = asyncio.run(go())
    out = getattr(args, "output", None)
    msg = "Store the session ONLY as secret TG_SESSION. It grants full access to your Telegram account."
    if out:
        path = Path(out)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(session + "\n", encoding="utf-8")
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
        print(msg)
        print(f"Session written to: {path}")
    else:
        print("\n" + msg)
        print("WARNING: session is sensitive; prefer --output /secure/path and avoid shell history/log capture.\n")
        print(session)
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="tg2bale_relay", description="Telegram to Bale relay")
    p.add_argument("--version", action="version", version=__version__)
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="run the relay (bounded by RUN_SECONDS)")
    r.add_argument("--run-seconds", type=int, default=None)
    r.set_defaults(fn=cmd_run)
    c = sub.add_parser("check-config", help="validate configuration")
    c.add_argument("--allow-missing-telegram", action="store_true")
    c.set_defaults(fn=cmd_check_config)
    sub.add_parser("status", help="queue counts and recent failures").set_defaults(fn=cmd_status)
    rf = sub.add_parser("retry-failed", help="requeue failed jobs")
    rf.add_argument("--tenant")
    rf.add_argument("--include-parked", action="store_true", help="also requeue parked poison jobs")
    rf.set_defaults(fn=cmd_retry_failed)
    sn = sub.add_parser("snapshot", help="write a consistent state archive (db + journal)")
    sn.add_argument("--out", required=True)
    sn.set_defaults(fn=cmd_snapshot)
    rs = sub.add_parser("restore", help="restore a state archive")
    rs.add_argument("--in", dest="input", required=True)
    rs.add_argument("--force", action="store_true")
    rs.set_defaults(fn=cmd_restore)
    pr = sub.add_parser("probe", help="ffprobe summary of a video")
    pr.add_argument("file")
    pr.set_defaults(fn=cmd_probe)
    sm = sub.add_parser("smoke-bale", help="verify a tenant's Bale token (and optionally send a test message)")
    sm.add_argument("tenant")
    sm.add_argument("--send", action="store_true")
    sm.set_defaults(fn=cmd_smoke_bale)
    gs = sub.add_parser("generate-session", help="interactive Telegram login; prints a session string (prefer --output)")
    gs.add_argument("--output", help="write session string to file (chmod 600) instead of stdout")
    gs.set_defaults(fn=cmd_generate_session)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return int(args.fn(args) or 0)
    except ConfigError as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return 2
    except RelayError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
