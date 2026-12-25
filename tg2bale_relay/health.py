"""Tiny dependency-free HTTP health endpoint (GET /healthz, /readyz). Disabled when port is 0."""

from __future__ import annotations

import asyncio
import hmac
import json
import shutil
import time
from typing import Any, Awaitable, Callable

StatusFn = Callable[[], Awaitable[dict[str, Any]]]


async def build_status(db: Any, settings: Any, started: float) -> dict[str, Any]:
    return {
        "status": "ok",
        "uptime_seconds": round(time.time() - started, 1),
        "jobs": await db.status_counts(),
        "ffmpeg": shutil.which("ffmpeg") is not None,
        "ffprobe": shutil.which("ffprobe") is not None,
        "video_split": {"enabled": settings.video_split_enabled, "mode": settings.video_split_mode},
    }


async def start_health_server(
    host: str, port: int, status_fn: StatusFn, *, token: str = ""
) -> asyncio.AbstractServer | None:
    if port <= 0:
        return None

    def _write(writer: asyncio.StreamWriter, body: bytes, code: str) -> None:
        writer.write(
            f"HTTP/1.1 {code}\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
            + body
        )

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            line = await asyncio.wait_for(reader.readline(), timeout=5)
            headers: dict[str, str] = {}
            while True:
                raw = await asyncio.wait_for(reader.readline(), timeout=5)
                if raw in (b"\r\n", b"\n", b""):
                    break
                if b":" in raw:
                    k, v = raw.split(b":", 1)
                    headers[k.decode(errors="ignore").strip().lower()] = v.decode(errors="ignore").strip()
            path = line.split(b" ")[1].decode(errors="ignore") if line.count(b" ") >= 2 else "/"
            if token:
                provided = headers.get("x-health-token", "")
                auth = headers.get("authorization", "")
                if auth.lower().startswith("bearer "):
                    provided = auth[7:].strip() or provided
                if not hmac.compare_digest(provided, token):
                    _write(writer, b'{"error":"unauthorized"}', "401 Unauthorized")
                    await writer.drain()
                    return
            if path in ("/healthz", "/readyz", "/"):
                _write(writer, json.dumps(await status_fn()).encode(), "200 OK")
            else:
                _write(writer, b'{"error":"not found"}', "404 Not Found")
            await writer.drain()
        except Exception:
            pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    # Security default: caller passes settings.health_host (localhost unless explicitly exposed).
    return await asyncio.start_server(handle, host, port)
