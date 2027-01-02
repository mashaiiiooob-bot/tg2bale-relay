from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping

from .errors import ConfigError

MiB = 1024 * 1024
_TENANT_ID = re.compile(r"^[A-Za-z0-9_-]{1,40}$")
_TRUE = {"1", "true", "yes", "on"}


def _int(env: Mapping[str, str], name: str, default: int, minimum: int | None = None) -> int:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        value = default
    else:
        try:
            value = int(raw.strip())
        except ValueError as exc:
            raise ConfigError(f"{name} must be an integer") from exc
    if minimum is not None and value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}")
    return value


def _float(env: Mapping[str, str], name: str, default: float, minimum: float | None = None) -> float:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        value = default
    else:
        try:
            value = float(raw.strip())
        except ValueError as exc:
            raise ConfigError(f"{name} must be a number") from exc
    if minimum is not None and value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}")
    return value


def _bool(env: Mapping[str, str], name: str, default: bool) -> bool:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in _TRUE


def _choice(env: Mapping[str, str], name: str, default: str, allowed: set[str]) -> str:
    value = (env.get(name) or default).strip().lower()
    if value not in allowed:
        raise ConfigError(f"{name} must be one of {'|'.join(sorted(allowed))}, got {value!r}")
    return value


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    temp_dir: Path
    db_path: Path
    tenants_file: Path
    tenants_json: str
    log_level: str
    log_json: bool
    workers: int
    download_connections: int
    status_chat_id: str
    status_interval: float
    poll_interval: float
    run_seconds: int
    drain_seconds: int
    max_attempts: int
    retry_base_seconds: float
    retry_max_seconds: float
    job_timeout_seconds: float
    temp_max_age_seconds: int
    job_retention_days: int
    health_host: str
    health_port: int
    max_message_age_hours: int
    backfill_limit: int
    max_download_bytes: int
    ambiguous_policy: str
    # video splitting
    video_split_enabled: bool
    bale_video_max_bytes: int
    bale_file_max_bytes: int
    bale_photo_max_bytes: int
    video_split_target_bytes: int
    video_split_mode: str
    video_split_max_concurrent: int
    video_split_timeout: float
    video_split_preset: str
    video_split_max_attempts: int
    video_split_max_parts: int
    video_min_part_bytes: int
    video_verify_decode: bool
    video_split_cleanup: bool
    part_label: str
    # telegram credentials (never logged)
    tg_api_id: int | None = field(default=None, repr=False)
    tg_api_hash: str = field(default="", repr=False)
    tg_session: str = field(default="", repr=False)
    bale_control_token: str = field(default="", repr=False)
    bale_control_chat_id: str = ""
    bale_control_admin_ids: tuple[int, ...] = ()

    @property
    def bale_control_enabled(self) -> bool:
        return bool(self.bale_control_token and self.bale_control_chat_id and self.bale_control_admin_ids)

    @property
    def journal_dir(self) -> Path:
        return self.data_dir / "upload_journal"

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Settings":
        env = os.environ if env is None else env
        data_dir = Path(env.get("DATA_DIR") or "./data").expanduser().resolve()
        temp_dir = Path(env.get("TEMP_DIR") or data_dir / "tmp").expanduser().resolve()
        db_path = Path(env.get("DB_PATH") or data_dir / "relay.sqlite3").expanduser().resolve()
        api_id_raw = (env.get("TG_API_ID") or "").strip()
        control_admin_raw = (env.get("BALE_CONTROL_ADMIN_IDS") or "").strip()
        try:
            control_admin_ids = tuple(dict.fromkeys(
                int(value.strip()) for value in control_admin_raw.split(",") if value.strip()
            ))
        except ValueError as exc:
            raise ConfigError("BALE_CONTROL_ADMIN_IDS must be comma-separated numeric user IDs") from exc
        if any(value <= 0 for value in control_admin_ids):
            raise ConfigError("BALE_CONTROL_ADMIN_IDS must contain positive numeric user IDs")
        control_token = (env.get("BALE_CONTROL_TOKEN") or "").strip()
        control_chat = (env.get("BALE_CONTROL_CHAT_ID") or "").strip()
        if any((control_token, control_chat, control_admin_raw)) and not all((control_token, control_chat, control_admin_ids)):
            raise ConfigError("configure BALE_CONTROL_TOKEN, BALE_CONTROL_CHAT_ID and BALE_CONTROL_ADMIN_IDS together")
        part_label = env.get("PART_LABEL") or "Part {i}/{n}"
        try:
            part_label.format(i=1, n=2)
        except (KeyError, IndexError, ValueError) as exc:
            raise ConfigError("PART_LABEL may only use {i} and {n}") from exc

        s = cls(
            data_dir=data_dir,
            temp_dir=temp_dir,
            db_path=db_path,
            tenants_file=Path(env.get("TENANTS_FILE") or "./config/tenants.json").expanduser(),
            tenants_json=env.get("TENANTS_JSON") or "",
            log_level=(env.get("LOG_LEVEL") or "INFO").upper(),
            log_json=_bool(env, "LOG_JSON", False),
            workers=_int(env, "WORKERS", 4, 1),
            download_connections=min(_int(env, "DOWNLOAD_CONNECTIONS", 8, 1), 16),
            status_chat_id=(env.get("STATUS_CHAT_ID") or "").strip(),
            status_interval=_float(env, "STATUS_INTERVAL", 5.0, 2.0),
            poll_interval=_float(env, "POLL_INTERVAL", 3.0, 1.0),
            run_seconds=_int(env, "RUN_SECONDS", 0, 0),
            drain_seconds=_int(env, "DRAIN_SECONDS", 300, 0),
            max_attempts=_int(env, "MAX_ATTEMPTS", 8, 1),
            retry_base_seconds=_float(env, "RETRY_BASE_SECONDS", 15.0, 0.1),
            retry_max_seconds=_float(env, "RETRY_MAX_SECONDS", 1800.0, 1.0),
            job_timeout_seconds=_float(env, "JOB_TIMEOUT_SECONDS", 3600.0, 10.0),
            temp_max_age_seconds=_int(env, "TEMP_MAX_AGE_SECONDS", 86400, 600),
            job_retention_days=_int(env, "JOB_RETENTION_DAYS", 14, 1),
            health_host=env.get("HEALTH_HOST") or "127.0.0.1",
            health_port=_int(env, "HEALTH_PORT", 0, 0),
            max_message_age_hours=_int(env, "MAX_MESSAGE_AGE_HOURS", 0, 0),
            backfill_limit=_int(env, "BACKFILL_LIMIT", 0, 0),
            max_download_bytes=_int(env, "MAX_DOWNLOAD_BYTES", 2048 * MiB, MiB),
            ambiguous_policy=_choice(env, "AMBIGUOUS_POLICY", "resend", {"resend", "skip"}),
            video_split_enabled=_bool(env, "VIDEO_SPLIT_ENABLED", True),
            bale_video_max_bytes=_int(env, "BALE_VIDEO_MAX_BYTES", 50 * MiB, 1024),
            bale_file_max_bytes=_int(env, "BALE_FILE_MAX_BYTES", 50 * MiB, 1024),
            bale_photo_max_bytes=_int(env, "BALE_PHOTO_MAX_BYTES", 10 * MiB, 1024),
            video_split_target_bytes=_int(env, "VIDEO_SPLIT_TARGET_BYTES", 47 * MiB, 1024),
            video_split_mode=_choice(env, "VIDEO_SPLIT_MODE", "auto", {"auto", "copy", "reencode"}),
            video_split_max_concurrent=_int(env, "VIDEO_SPLIT_MAX_CONCURRENT", 1, 1),
            video_split_timeout=_float(env, "VIDEO_SPLIT_TIMEOUT", 1800.0, 10.0),
            video_split_preset=_choice(
                env,
                "VIDEO_SPLIT_PRESET",
                "veryfast",
                {"ultrafast", "superfast", "veryfast", "faster", "fast", "medium", "slow"},
            ),
            video_split_max_attempts=_int(env, "VIDEO_SPLIT_MAX_ATTEMPTS", 4, 1),
            video_split_max_parts=_int(env, "VIDEO_SPLIT_MAX_PARTS", 200, 2),
            video_min_part_bytes=_int(env, "VIDEO_MIN_PART_BYTES", 100 * 1024, 1024),
            video_verify_decode=_bool(env, "VIDEO_VERIFY_DECODE", False),
            video_split_cleanup=_bool(env, "VIDEO_SPLIT_CLEANUP", True),
            part_label=part_label,
            tg_api_id=int(api_id_raw) if api_id_raw.isdigit() else None,
            tg_api_hash=(env.get("TG_API_HASH") or "").strip(),
            tg_session=(env.get("TG_SESSION") or "").strip(),
            bale_control_token=control_token,
            bale_control_chat_id=control_chat,
            bale_control_admin_ids=control_admin_ids,
        )
        if s.video_split_enabled and s.video_split_target_bytes >= s.bale_video_max_bytes:
            raise ConfigError(
                "VIDEO_SPLIT_TARGET_BYTES must be smaller than BALE_VIDEO_MAX_BYTES "
                f"({s.video_split_target_bytes} >= {s.bale_video_max_bytes})"
            )
        return s

    def require_telegram(self) -> None:
        missing = [
            name
            for name, ok in (
                ("TG_API_ID", self.tg_api_id is not None),
                ("TG_API_HASH", bool(self.tg_api_hash)),
                ("TG_SESSION", bool(self.tg_session)),
            )
            if not ok
        ]
        if missing:
            raise ConfigError("missing Telegram credentials: " + ", ".join(missing))


@dataclass(frozen=True)
class BaleConfig:
    token: str = field(repr=False)
    chat_id: str
    base_url: str = "https://tapi.bale.ai"
    photo_max_bytes: int = 10 * MiB
    video_max_bytes: int = 50 * MiB
    file_max_bytes: int = 50 * MiB
    timeout_seconds: float = 600.0


@dataclass(frozen=True)
class TenantConfig:
    id: str
    sources: tuple[str, ...]
    bale: BaleConfig
    send_unsupported_notice: bool = False
    standby_delay_seconds: int = 0
    standby_state_url: str = ""
    # The ONE source the standby watermark belongs to (e.g. "@warroom").
    # A tenant may carry routes for many other sources; their message IDs
    # must never be compared against, or written into, this watermark.
    standby_source: str = ""


def normalize_source(value: Any) -> str:
    text = str(value).strip()
    for prefix in ("https://t.me/", "http://t.me/", "t.me/"):
        if text.startswith(prefix):
            text = text[len(prefix):]
    text = text.strip("/")
    if not text:
        raise ConfigError("empty Telegram source")
    if text.lstrip("-").isdigit():
        return text
    return text if text.startswith("@") else "@" + text


def load_tenants(settings: Settings, env: Mapping[str, str] | None = None) -> list[TenantConfig]:
    env = os.environ if env is None else env
    # Tenants may come from TENANTS_JSON (secret) and/or the tenants file in
    # the repo; both are merged, with the secret winning on duplicate ids so
    # extra routes can be added in the file without touching the secret.
    sources: list[tuple[str, str]] = []
    if settings.tenants_json.strip():
        sources.append((settings.tenants_json, "TENANTS_JSON"))
    if settings.tenants_file.is_file():
        sources.append((settings.tenants_file.read_text(encoding="utf-8"), str(settings.tenants_file)))
    if not sources:
        raise ConfigError("no tenants configured: set TENANTS_JSON or provide TENANTS_FILE")
    items: list[Any] = []
    merged_ids: set[str] = set()
    for raw_text, origin in sources:
        try:
            doc = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            raise ConfigError(f"{origin} is not valid JSON: {exc.msg} (line {exc.lineno})") from exc
        doc_items = doc.get("tenants") if isinstance(doc, dict) else doc
        if not isinstance(doc_items, list) or not doc_items:
            raise ConfigError(f"{origin} must contain a non-empty 'tenants' list")
        for entry in doc_items:
            entry_id = str(entry.get("id", "")).strip() if isinstance(entry, dict) else ""
            if entry_id and entry_id in merged_ids:
                continue
            if entry_id:
                merged_ids.add(entry_id)
            items.append(entry)

    tenants: list[TenantConfig] = []
    seen: set[str] = set()
    for item in items:
        if not isinstance(item, dict):
            raise ConfigError("each tenant must be an object")
        tid = str(item.get("id", "")).strip()
        if not _TENANT_ID.match(tid):
            raise ConfigError(f"invalid tenant id {tid!r} (use letters, digits, '_' or '-')")
        if tid in seen:
            raise ConfigError(f"duplicate tenant id {tid}")
        seen.add(tid)
        tg = item.get("telegram") or {}
        sources = tuple(dict.fromkeys(normalize_source(s) for s in tg.get("sources", [])))
        if not sources:
            raise ConfigError(f"tenant {tid}: telegram.sources is empty")
        bale_raw = item.get("bale") or {}
        token_env = str(bale_raw.get("token_env") or "BALE_TOKEN")
        token = (env.get(token_env) or "").strip()
        if not token:
            raise ConfigError(f"tenant {tid}: environment variable {token_env} is empty or unset")
        chat_id = str(bale_raw.get("chat_id", "")).strip()
        if not chat_id:
            raise ConfigError(f"tenant {tid}: bale.chat_id is required")
        opts = item.get("options") or {}

        def opt(name: str, default: int) -> int:
            try:
                value = int(opts.get(name, default))
            except (TypeError, ValueError) as exc:
                raise ConfigError(f"tenant {tid}: option {name} must be an integer") from exc
            if value < 1024:
                raise ConfigError(f"tenant {tid}: option {name} must be >= 1024")
            return value

        tenants.append(
            TenantConfig(
                id=tid,
                sources=sources,
                bale=BaleConfig(
                    token=token,
                    chat_id=chat_id,
                    base_url=str(bale_raw.get("base_url", "https://tapi.bale.ai")).rstrip("/"),
                    photo_max_bytes=opt("bale_photo_max_bytes", settings.bale_photo_max_bytes),
                    video_max_bytes=opt("bale_video_max_bytes", settings.bale_video_max_bytes),
                    file_max_bytes=opt("bale_file_max_bytes", settings.bale_file_max_bytes),
                    timeout_seconds=float(opts.get("bale_timeout_seconds", 600)),
                ),
                send_unsupported_notice=bool(opts.get("send_unsupported_notice", False)),
                standby_delay_seconds=max(0, int(opts.get("standby_delay_seconds", 0) or 0)),
                standby_state_url=str(opts.get("standby_state_url", "") or "").strip(),
                standby_source=(normalize_source(opts["standby_source"])
                                if str(opts.get("standby_source", "") or "").strip() else ""),
            )
        )
    return tenants
