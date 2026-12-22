import dataclasses
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from tg2bale_relay.models import JobKind
from tg2bale_relay.service import run_service
from tg2bale_relay.telegram_source import classify_message
from tests.helpers import FFMPEG, FakeBale, FakeFetcher, Harness, make_video


class FakeSource(FakeFetcher):
    def __init__(self, src, db, tenant):
        super().__init__(src)
        self.db, self.tenant, self.polls, self.started, self.stopped = db, tenant, 0, False, False

    async def start(self):
        self.started = True

    async def stop(self):
        self.stopped = True

    async def poll_once(self):
        self.polls += 1
        if self.polls == 1:
            items = [{"source_message_id": 1, "kind": "text", "payload": {"text": "first"}},
                     {"source_message_id": 2, "kind": "text", "payload": {"text": "second"}}]
            return await self.db.enqueue_batch("t1", "@src", items, 2, 8)
        return 0


class ServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_bounded_run_delivers_in_order_and_exits_cleanly(self):
        server = FakeBale()
        tmp = tempfile.TemporaryDirectory()
        src = Path(tmp.name) / "x.bin"
        src.write_bytes(b"x")
        h = Harness(server, src, RUN_SECONDS="3", POLL_INTERVAL="1", WORKERS="2")
        h.db_sync.close()
        holder = {}
        try:
            code = await run_service(h.settings, h.tenants, lambda adb: holder.setdefault("s", FakeSource(src, adb, h.tenants[0])))
            self.assertEqual(code, 0)
            self.assertEqual([c["fields"]["text"] for c in server.sent("sendMessage")], ["first", "second"])
            self.assertTrue(holder["s"].started and holder["s"].stopped)
        finally:
            server.close()
            tmp.cleanup()

    async def test_crash_recovery_requeues_processing_jobs(self):
        server = FakeBale()
        tmp = tempfile.TemporaryDirectory()
        src = Path(tmp.name) / "x.bin"
        src.write_bytes(b"x")
        h = Harness(server, src, RUN_SECONDS="2", POLL_INTERVAL="1")
        job = await h.enqueue(1, "text", {"text": "survivor"})      # claimed -> 'processing', then 'crash'
        self.assertEqual(h.db_sync.job_row(job.id)["status"], "processing")
        h.db_sync.close()
        holder = {}
        try:
            await run_service(h.settings, h.tenants, lambda adb: holder.setdefault("s", FakeSource(src, adb, h.tenants[0])))
            texts = [c["fields"]["text"] for c in server.sent("sendMessage")]
            self.assertIn("survivor", texts)
        finally:
            server.close()
            tmp.cleanup()


class ClassifyTests(unittest.TestCase):
    def msg(self, **kw):
        base = dict(action=None, raw_text="", media=None, photo=None, video=None, video_note=None, voice=None,
                    audio=None, document=None, sticker=None, poll=None, file=None)
        base.update(kw)
        return SimpleNamespace(**base)

    def test_classify(self):
        self.assertEqual(classify_message(self.msg(raw_text="hi"))[0], JobKind.TEXT)
        self.assertIsNone(classify_message(self.msg()))
        self.assertIsNone(classify_message(self.msg(action=object(), raw_text="joined")))
        f = SimpleNamespace(name="a.mp4", mime_type="video/mp4", size=10, duration=3, width=2, height=2)
        kind, payload = classify_message(self.msg(media=object(), video=object(), file=f, raw_text="cap"))
        self.assertEqual(kind, JobKind.VIDEO)
        self.assertEqual(payload["media"]["caption"], "cap")
        self.assertIsNone(classify_message(self.msg(media=object(), sticker=object())))
        kind, _ = classify_message(self.msg(media=object(), document=object(), file=SimpleNamespace(name="a.zip", mime_type="application/zip", size=1, duration=None, width=None, height=None)))
        self.assertEqual(kind, JobKind.DOCUMENT)


if __name__ == "__main__":
    unittest.main()
