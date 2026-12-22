"""Tiny dependency-free HTTP health endpoint (GET /healthz, /readyz). Disabled when port is 0."""

from __future__ import annotations

import asyncio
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


async def start_health_server(host: str, port: int, status_fn: StatusFn) -> asyncio.AbstractServer | None:
    if port <= 0:
        return None

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            line = await asyncio.wait_for(reader.readline(), timeout=5)
            while (await asyncio.wait_for(reader.readline(), timeout=5)) not in (b"\r\n", b"\n", b""):
                pass
            path = line.split(b" ")[1].decode() if line.count(b" ") >= 2 else "/"
            if path in ("/healthz", "/readyz", "/"):
                body, code = json.dumps(await status_fn()).encode(), "200 OK"
            else:
                body, code = b'{"error":"not found"}', "404 Not Found"
            writer.write(
                f"HTTP/1.1 {code}\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode() + body
            )
            await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()

    return await asyncio.start_server(handle, host, port)
