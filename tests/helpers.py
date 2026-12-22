from __future__ import annotations

import json
import shutil
import subprocess
import tempfile
import threading
from email.parser import BytesParser
from email.policy import default as email_policy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from tg2bale_relay.config import Settings, load_tenants
from tg2bale_relay.db import AsyncDB, Database
from tg2bale_relay.delivery import DeliveryEngine, TenantRuntime
from tg2bale_relay.bale import BaleClient

FFMPEG = shutil.which("ffmpeg")
TOKEN = "123456:TESTTOKEN_abcdef"


def make_video(path: Path, seconds: int = 12, kbps: int = 400, codec: str = "libx264") -> Path:
    cmd = [
        "ffmpeg", "-nostdin", "-y", "-loglevel", "error",
        "-f", "lavfi", "-i", f"testsrc=duration={seconds}:size=320x240:rate=25",
        "-f", "lavfi", "-i", f"sine=frequency=440:duration={seconds}",
        "-c:v", codec, "-preset", "ultrafast", "-g", "25", "-b:v", f"{kbps}k",
        "-c:a", "aac", "-b:a", "64k", "-shortest", str(path),
    ]
    subprocess.run(cmd, check=True)
    return path


class FakeBale:
    """Minimal Bale Bot API double. `script[method]` is a list of HTTP statuses consumed per call."""

    def __init__(self) -> None:
        self.calls: list[dict] = []
        self.script: dict[str, list[int | None]] = {}
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):  # silence
                pass

            def do_POST(self):
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length)
                method = self.path.rsplit("/", 1)[-1]
                ctype = self.headers.get("Content-Type", "")
                fields, fname, fsize = {}, None, 0
                if ctype.startswith("multipart/"):
                    msg = BytesParser(policy=email_policy).parsebytes(
                        b"Content-Type: " + ctype.encode() + b"\r\n\r\n" + body
                    )
                    for part in msg.iter_parts():
                        name = part.get_param("name", header="content-disposition")
                        if part.get_filename():
                            fname, fsize = part.get_filename(), len(part.get_payload(decode=True))
                        else:
                            fields[name] = part.get_content()
                elif body:
                    fields = json.loads(body)
                scripted = outer.script.get(method, [])
                status = scripted.pop(0) if scripted else None
                outer.calls.append({"method": method, "fields": fields, "file": fname, "size": fsize, "status": status or 200})
                if status:
                    payload = json.dumps({"ok": False, "description": f"scripted {status}"}).encode()
                    self.send_response(status)
                else:
                    payload = json.dumps({"ok": True, "result": {"message_id": len(outer.calls)}}).encode()
                    self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()

    def sent(self, method: str) -> list[dict]:
        return [c for c in self.calls if c["method"] == method and c["status"] == 200]


class FakeFetcher:
    def __init__(self, src: Path) -> None:
        self.src = src
        self.downloads = 0

    async def fetch_message(self, tenant, source, message_id):
        return {"id": message_id}

    async def download(self, message, target: Path) -> Path:
        self.downloads += 1
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(self.src, target)
        return target


class Harness:
    def __init__(self, server: FakeBale, src: Path, **env_extra: str) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="relay-test-"))
        env = {
            "DATA_DIR": str(self.tmp / "data"),
            "BALE_VIDEO_MAX_BYTES": "300000", "BALE_FILE_MAX_BYTES": "300000",
            "VIDEO_SPLIT_TARGET_BYTES": "250000", "VIDEO_MIN_PART_BYTES": "2048",
            "VIDEO_SPLIT_PRESET": "ultrafast", "RETRY_BASE_SECONDS": "0.1",
            "TENANTS_JSON": json.dumps({"tenants": [{
                "id": "t1", "telegram": {"sources": ["@src"]},
                "bale": {"chat_id": "@dest", "base_url": server.url, "token_env": "TEST_BALE_TOKEN"},
            }]}),
            "TEST_BALE_TOKEN": TOKEN,
        }
        env.update(env_extra)
        self.env = env
        self.settings = Settings.from_env(env)
        self.tenants = load_tenants(self.settings, env)
        self.db_sync = Database(self.settings.db_path)
        self.db = AsyncDB(self.db_sync)
        self.fetcher = FakeFetcher(src)
        runtimes = {t.id: TenantRuntime(t, BaleClient(t.bale)) for t in self.tenants}
        self.engine = DeliveryEngine(self.settings, self.db, runtimes, self.fetcher)

    async def enqueue(self, message_id: int, kind: str, payload: dict):
        self.db_sync.enqueue_batch("t1", "@src", [{"source_message_id": message_id, "kind": kind, "payload": payload}], message_id, 8)
        return await self.db.claim_job("test", 600)

    async def enqueue_video(self, message_id: int = 1, caption: str = "My holiday clip", size: int | None = None):
        spec = {"kind": "video", "caption": caption, "file_name": "clip.mp4", "mime_type": "video/mp4",
                "size": size or self.fetcher.src.stat().st_size, "duration": 12, "width": 320, "height": 240}
        return await self.enqueue(message_id, "video", {"media": spec})

    def close(self) -> None:
        self.db_sync.close()
        shutil.rmtree(self.tmp, ignore_errors=True)
