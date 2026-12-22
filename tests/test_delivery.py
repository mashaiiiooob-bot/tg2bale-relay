import json
import shutil
import tempfile
import time
import unittest
from pathlib import Path

from tg2bale_relay.errors import MediaTooLargeError, PermanentError, TransientError
from tg2bale_relay.journal import UploadJournal
from tg2bale_relay.logging_setup import redact, register_secret
from tg2bale_relay.worker import WorkerPool, backoff_delay, cleanup_temp
from tests.helpers import FFMPEG, TOKEN, FakeBale, Harness, make_video

PART_STATES = lambda h, job: [p["status"] for p in h.db_sync.get_parts(h.db_sync.get_split_by_job(job.id)["id"])]


@unittest.skipUnless(FFMPEG, "ffmpeg not installed")
class DeliveryTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.big = make_video(Path(cls.tmp.name) / "big.mp4", 12, 400)      # ~730 KB > 300 KB limit
        cls.small = make_video(Path(cls.tmp.name) / "small.mp4", 3, 200)   # < limit

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def setUp(self):
        self.server = FakeBale()
        self.h: Harness | None = None

    def tearDown(self):
        self.server.close()
        if self.h:
            self.h.close()

    def harness(self, src=None, **env):
        self.h = Harness(self.server, src or self.big, **env)
        return self.h

    async def test_text_message(self):
        h = self.harness()
        job = await h.enqueue(1, "text", {"text": "hello bale"})
        await h.engine.process(job)
        self.assertEqual(self.server.sent("sendMessage")[0]["fields"]["text"], "hello bale")
        self.assertEqual(self.server.sent("sendMessage")[0]["fields"]["chat_id"], "@dest")

    async def test_small_video_sent_once_and_deduplicated(self):
        h = self.harness(self.small)
        first = await h.enqueue_video(1, "cap")
        await h.engine.process(first)
        await h.db.complete_job(first.id)
        self.assertEqual(len(self.server.sent("sendVideo")), 1)
        self.assertEqual(self.server.sent("sendVideo")[0]["fields"]["caption"], "cap")
        await h.engine.process(await h.enqueue_video(2, "cap"))  # identical content
        self.assertEqual(len(self.server.sent("sendVideo")), 1)

    async def test_large_video_split_in_order_with_captions(self):
        h = self.harness()
        job = await h.enqueue_video(1, "My holiday clip")
        await h.engine.process(job)
        calls = self.server.sent("sendVideo")
        n = len(calls)
        self.assertGreaterEqual(n, 2)
        for i, c in enumerate(calls, 1):
            self.assertIn(f"Part {i}/{n}", c["fields"]["caption"])
            self.assertLessEqual(c["size"], 250_000)
        self.assertTrue(calls[0]["fields"]["caption"].endswith("\n\nMy holiday clip"))   # original caption: first part only
        self.assertNotIn("\n\n", calls[1]["fields"]["caption"])
        self.assertEqual(set(PART_STATES(h, job)), {"done"})
        self.assertIsNotNone(h.db_sync.get_split_by_job(job.id)["completed_at"])
        self.assertFalse(h.engine.job_dir(job).exists())            # temp cleaned
        self.assertFalse((h.settings.journal_dir / "t1" / str(job.id)).exists())

    async def test_tenant_limit_overrides_target(self):
        tenants = {"tenants": [{"id": "t1", "telegram": {"sources": ["@src"]},
                  "bale": {"chat_id": "@dest", "base_url": self.server.url, "token_env": "TEST_BALE_TOKEN"},
                  "options": {"bale_video_max_bytes": 150000}}]}
        h = self.harness(TENANTS_JSON=json.dumps(tenants), VIDEO_MIN_PART_BYTES="2048")
        await h.engine.process(await h.enqueue_video(1))
        self.assertTrue(all(c["size"] <= 150000 * 0.94 for c in self.server.sent("sendVideo")))

    async def test_ambiguous_failure_then_resend_policy(self):
        h = self.harness()
        job = await h.enqueue_video(1)
        self.server.script["sendVideo"] = [None, 503]          # part 2 -> server error (outcome unknown)
        with self.assertRaises(TransientError) as ctx:
            await h.engine.process(job)
        self.assertTrue(ctx.exception.maybe_delivered)
        states = PART_STATES(h, job)
        self.assertEqual(states[:2], ["done", "sending"])
        split = h.db_sync.get_split_by_job(job.id)
        rec = h.engine.journal.read_validated(
            tenant_id="t1", job_id=job.id, split_uid=split["split_uid"], part_index=1,
            filename=h.db_sync.get_parts(split["id"])[1]["filename"],
            size_bytes=h.db_sync.get_parts(split["id"])[1]["size_bytes"],
            sha256=h.db_sync.get_parts(split["id"])[1]["sha256"])
        self.assertEqual(rec["state"], "sending")
        await h.engine.process(job)                              # resume
        total = len(h.db_sync.get_parts(split["id"]))
        self.assertEqual(len(self.server.sent("sendVideo")), total)   # part 1 NOT resent
        self.assertEqual(len([c for c in self.server.calls if c["method"] == "sendVideo"]), total + 1)  # part 2 sent twice

    async def test_ambiguous_skip_policy(self):
        h = self.harness(AMBIGUOUS_POLICY="skip")
        job = await h.enqueue_video(1)
        self.server.script["sendVideo"] = [None, 503]
        with self.assertRaises(TransientError):
            await h.engine.process(job)
        await h.engine.process(job)
        split = h.db_sync.get_split_by_job(job.id)
        parts = h.db_sync.get_parts(split["id"])
        self.assertIn("assumed", parts[1]["note"])
        self.assertEqual(len(self.server.sent("sendVideo")), len(parts) - 1)

    async def test_definite_rejection_is_not_ambiguous(self):
        h = self.harness()
        job = await h.enqueue_video(1)
        self.server.script["sendVideo"] = [None, 400]
        with self.assertRaises(PermanentError):
            await h.engine.process(job)
        self.assertEqual(PART_STATES(h, job)[1], "failed")

    async def test_journal_recovers_when_db_is_behind(self):
        h = self.harness()
        job = await h.enqueue_video(1)
        self.server.script["sendVideo"] = [None, 503]
        with self.assertRaises(TransientError):
            await h.engine.process(job)
        split = h.db_sync.get_split_by_job(job.id)
        part0 = h.db_sync.get_parts(split["id"])[0]
        h.db_sync.conn.execute("UPDATE video_parts SET status='pending' WHERE id=?", (part0["id"],))  # simulate lost DB write
        await h.engine.process(job)
        calls = [c for c in self.server.calls if c["method"] == "sendVideo" and c["status"] == 200]
        self.assertEqual(len(calls), len(h.db_sync.get_parts(split["id"])))  # part 1 not re-uploaded
        self.assertEqual(h.db_sync.get_parts(split["id"])[0]["note"], "recovered from journal")

    async def test_journal_with_foreign_identity_is_ignored(self):
        h = self.harness()
        job = await h.enqueue_video(1)
        self.server.script["sendVideo"] = [503]
        with self.assertRaises(TransientError):
            await h.engine.process(job)
        j = UploadJournal(h.settings.journal_dir)
        rec = next((h.settings.journal_dir / "t1" / str(job.id)).glob("part_0000.json"))
        data = json.loads(rec.read_text())
        data.update(state="sent", split_uid="deadbeef")           # forged / stale record from another split
        rec.write_text(json.dumps(data))
        await h.engine.process(job)
        calls = [c for c in self.server.calls if c["method"] == "sendVideo" and c["status"] == 200]
        self.assertEqual(len(calls), len(h.db_sync.get_parts(h.db_sync.get_split_by_job(job.id)["id"])))

    async def test_missing_split_files_rebuilt_deterministically(self):
        h = self.harness(VIDEO_SPLIT_MODE="copy")
        job = await h.enqueue_video(1)
        self.server.script["sendVideo"] = [None, 503]
        with self.assertRaises(TransientError):
            await h.engine.process(job)
        shutil.rmtree(h.engine.job_dir(job))                     # ephemeral runner lost everything
        await h.engine.process(job)
        parts = h.db_sync.get_parts(h.db_sync.get_split_by_job(job.id)["id"])
        self.assertEqual({p["status"] for p in parts}, {"done"})
        ok = [c for c in self.server.calls if c["method"] == "sendVideo" and c["status"] == 200]
        self.assertEqual(len(ok), len(parts))                    # no duplicate of part 1
        self.assertEqual(h.fetcher.downloads, 2)

    async def test_non_video_over_limit_is_permanent(self):
        h = self.harness()
        spec = {"kind": "document", "file_name": "big.bin", "mime_type": "application/zip", "size": self.big.stat().st_size}
        job = await h.enqueue(1, "document", {"media": spec})
        with self.assertRaises(MediaTooLargeError):
            await h.engine.process(job)

    async def test_worker_retry_and_cleanup_protects_active_jobs(self):
        h = self.harness()
        self.server.script["sendMessage"] = [500]
        h.db_sync.enqueue_batch("t1", "@src", [{"source_message_id": 5, "kind": "text", "payload": {"text": "x"}}], 5, 3)
        pool = WorkerPool(h.settings, h.db, h.engine)
        job = await h.db.claim_job("w", 60)
        await pool._run(job)
        row = h.db_sync.job_row(job.id)
        self.assertEqual(row["status"], "pending")
        self.assertIn("server error", row["last_error"])
        old = time.time() - 10 * 86400
        for jid in (job.id, 9999):
            d = h.settings.temp_dir / "t1" / f"job_{jid}"
            d.mkdir(parents=True)
            import os; os.utime(d, (old, old))
        removed = cleanup_temp(h.settings.temp_dir, 86400, h.db_sync.active_job_ids(), set())
        self.assertEqual(removed, 1)
        self.assertTrue((h.settings.temp_dir / "t1" / f"job_{job.id}").exists())
        self.assertFalse((h.settings.temp_dir / "t1" / "job_9999").exists())

    def test_backoff_and_redaction(self):
        self.assertEqual([backoff_delay(a, 15, 100) for a in (1, 2, 3, 4, 5)], [15, 30, 60, 100, 100])
        register_secret(TOKEN)
        self.assertNotIn(TOKEN, redact(f"error calling https://x/bot{TOKEN}/sendVideo with {TOKEN}"))


if __name__ == "__main__":
    unittest.main()
