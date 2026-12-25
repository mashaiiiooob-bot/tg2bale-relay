"""File-based upload journal for video parts.

Written (fsync + atomic rename) BEFORE a part is sent ('sending') and AFTER Bale
acknowledges it ('sent'). Records are validated against the job/split/part identity
and file fingerprint before being trusted, so a stale or foreign record is ignored.

This narrows, but cannot close, the duplicate window: Bale has no idempotency key,
so a crash between Bale accepting a part and the 'sent' record leaves it ambiguous.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import time
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)
SCHEMA = 1
_IDENTITY = ("tenant_id", "job_id", "split_uid", "part_index", "filename", "size_bytes", "sha256")


class UploadJournal:
    def __init__(self, root: Path) -> None:
        self.root = Path(root)

    def _dir(self, tenant_id: str, job_id: int) -> Path:
        return self.root / tenant_id / str(job_id)

    def _path(self, tenant_id: str, job_id: int, part_index: int) -> Path:
        return self._dir(tenant_id, job_id) / f"part_{part_index:04d}.json"

    def write(self, *, state: str, bale_message_id: str | None = None, **identity: Any) -> None:
        if state not in {"sending", "sent", "failed"}:
            raise ValueError(state)
        missing = [k for k in _IDENTITY if k not in identity]
        if missing:
            raise ValueError(f"journal identity missing {missing}")
        record = {"schema": SCHEMA, "state": state, "bale_message_id": bale_message_id, "ts": time.time()}
        record.update({k: identity[k] for k in _IDENTITY})
        path = self._path(identity["tenant_id"], identity["job_id"], identity["part_index"])
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        with tmp.open("w", encoding="utf-8") as fh:
            json.dump(record, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        try:
            fd = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError:
            pass

    def read_validated(self, **identity: Any) -> dict[str, Any] | None:
        path = self._path(identity["tenant_id"], identity["job_id"], identity["part_index"])
        if not path.is_file():
            return None
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            logger.warning("journal record unreadable, ignoring: %s", path)
            return None
        if not isinstance(record, dict) or record.get("schema") != SCHEMA:
            logger.warning("journal record has unknown schema, ignoring: %s", path)
            return None
        for key in _IDENTITY:
            if record.get(key) != identity.get(key):
                logger.warning("journal record identity mismatch on %r, ignoring: %s", key, path)
                return None
        if record.get("state") not in {"sending", "sent", "failed"}:
            return None
        return record

    def clear_job(self, tenant_id: str, job_id: int) -> None:
        shutil.rmtree(self._dir(tenant_id, job_id), ignore_errors=True)


class DeliveryJournal:
    """Fsync'd journal for text chunks, single media, caption chunks and album items.

    Written 'sending' before calling Bale and 'sent' after a confirmed reply. A record is
    only trusted when destination and content fingerprint still match, so stale journal
    entries from restored/older state cannot suppress a legitimate new send.
    """

    SCHEMA = 1
    _IDENTITY = ("tenant_id", "job_id", "phase", "index", "destination", "fingerprint")

    def __init__(self, root: Path) -> None:
        self.root = Path(root)

    def _path(self, tenant_id: str, job_id: int, phase: str, index: int) -> Path:
        safe_phase = re.sub(r"[^a-z0-9_]", "_", phase.lower())[:32]
        return self.root / tenant_id / str(job_id) / f"delivery_{safe_phase}_{index:05d}.json"

    def write(self, *, state: str, bale_message_id: str | None = None, **identity: Any) -> None:
        if state not in {"sending", "sent", "failed"}:
            raise ValueError(state)
        missing = [k for k in self._IDENTITY if k not in identity]
        if missing:
            raise ValueError(f"delivery journal identity missing {missing}")
        record = {"schema": self.SCHEMA, "state": state, "bale_message_id": bale_message_id, "ts": time.time()}
        record.update({k: identity[k] for k in self._IDENTITY})
        path = self._path(identity["tenant_id"], int(identity["job_id"]), str(identity["phase"]), int(identity["index"]))
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        with tmp.open("w", encoding="utf-8") as fh:
            json.dump(record, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        try:
            fd = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError:
            pass

    def read_validated(self, **identity: Any) -> dict[str, Any] | None:
        path = self._path(identity["tenant_id"], int(identity["job_id"]), str(identity["phase"]), int(identity["index"]))
        if not path.is_file():
            return None
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            logger.warning("delivery journal record unreadable, ignoring: %s", path)
            return None
        if not isinstance(record, dict) or record.get("schema") != self.SCHEMA:
            logger.warning("delivery journal has unknown schema, ignoring: %s", path)
            return None
        for key in self._IDENTITY:
            expected = int(identity[key]) if key == "job_id" else identity[key]
            if key == "index":
                expected = int(identity[key])
            if record.get(key) != expected:
                logger.warning("delivery journal identity mismatch on %r, ignoring: %s", key, path)
                return None
        if record.get("state") not in {"sending", "sent", "failed"}:
            return None
        return record
