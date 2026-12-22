import json
import unittest

from tg2bale_relay.config import Settings, load_tenants, normalize_source
from tg2bale_relay.db import Database
from tg2bale_relay.errors import ConfigError
from tests.helpers import Harness  # noqa: F401  (import check)
import tempfile
from pathlib import Path


def tenants_env(**over):
    base = {"TENANTS_JSON": json.dumps({"tenants": [{"id": "a", "telegram": {"sources": ["t.me/chan", "-1001"]},
            "bale": {"chat_id": "@d", "token_env": "TK"}}]}), "TK": "999:SECRETSECRET"}
    base.update(over)
    return base


class ConfigTests(unittest.TestCase):
    def test_defaults_and_validation(self):
        s = Settings.from_env({})
        self.assertEqual(s.video_split_mode, "auto")
        with self.assertRaises(ConfigError):
            Settings.from_env({"VIDEO_SPLIT_TARGET_BYTES": "60000000"})
        with self.assertRaises(ConfigError):
            Settings.from_env({"VIDEO_SPLIT_MODE": "nope"})
        with self.assertRaises(ConfigError):
            Settings.from_env({"WORKERS": "0"})
        with self.assertRaises(ConfigError):
            Settings.from_env({"PART_LABEL": "{bad}"})

    def test_tenants(self):
        env = tenants_env()
        s = Settings.from_env(env)
        t = load_tenants(s, env)[0]
        self.assertEqual(t.sources, ("@chan", "-1001"))
        self.assertNotIn("SECRETSECRET", repr(t))
        self.assertEqual(t.bale.video_max_bytes, s.bale_video_max_bytes)

    def test_tenant_errors(self):
        for bad in ({"TK": ""}, {"TENANTS_JSON": "{"}, {"TENANTS_JSON": json.dumps({"tenants": [{"id": "../x", "telegram": {"sources": ["a"]}, "bale": {"chat_id": "1"}}]})}):
            env = tenants_env(**bad)
            with self.assertRaises(ConfigError):
                load_tenants(Settings.from_env(env), env)

    def test_normalize_source(self):
        self.assertEqual(normalize_source("https://t.me/foo/"), "@foo")
        self.assertEqual(normalize_source(-100123), "-100123")


class DbTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Database(Path(self.tmp.name) / "t.db")

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def item(self, mid):
        return {"source_message_id": mid, "kind": "text", "payload": {"text": str(mid)}}

    def test_enqueue_idempotent_and_cursor(self):
        self.assertEqual(self.db.enqueue_batch("t", "@s", [self.item(1), self.item(2)], 2, 3), 2)
        self.assertEqual(self.db.enqueue_batch("t", "@s", [self.item(2)], 2, 3), 0)
        self.assertEqual(self.db.get_cursor("t", "@s"), 2)
        self.db.set_cursor("t", "@s", 1)  # never moves backwards
        self.assertEqual(self.db.get_cursor("t", "@s"), 2)

    def test_per_source_ordering_blocks_later_jobs(self):
        self.db.enqueue_batch("t", "@s", [self.item(1), self.item(2)], 2, 3)
        self.db.enqueue_batch("t", "@other", [self.item(1)], 1, 3)
        j1 = self.db.claim_job("w", 60)
        j2 = self.db.claim_job("w", 60)
        self.assertEqual((j1.source, j1.source_message_id), ("@s", 1))
        self.assertEqual((j2.source, j2.source_message_id), ("@other", 1))  # @s#2 blocked behind @s#1
        self.assertIsNone(self.db.claim_job("w", 60))
        self.db.complete_job(j1.id)
        self.assertEqual(self.db.claim_job("w", 60).source_message_id, 2)

    def test_retry_exhaustion_requeue_and_recovery(self):
        self.db.enqueue_batch("t", "@s", [self.item(1)], 1, 2)
        j = self.db.claim_job("w", 60)
        self.assertEqual(self.db.retry_job(j.id, "e", 0), "pending")
        j = self.db.claim_job("w", 60)
        self.assertEqual(j.attempts, 2)
        self.assertEqual(self.db.retry_job(j.id, "e", 0), "failed")
        self.assertEqual(self.db.requeue_failed(), 1)
        j = self.db.claim_job("w", 60)
        self.assertEqual(self.db.recover_all_processing(), 1)
        self.db.claim_job("w", 60)
        self.db.release_job(j.id)
        self.assertEqual(self.db.job_row(j.id)["attempts"], 1)  # claimed twice, released once

    def test_split_transactions(self):
        self.db.enqueue_batch("t", "@s", [self.item(1)], 1, 3)
        j = self.db.claim_job("w", 60)
        parts = [{"filename": f"p{i}.mp4", "size_bytes": 10, "sha256": "x"} for i in range(3)]
        sid = self.db.create_split(job_id=j.id, tenant_id="t", destination_chat_id="d", title="T",
                                   original_caption="", split_mode="copy", split_dir="/x", parts=parts)
        ps = self.db.get_parts(sid)
        self.assertEqual([p["part_index"] for p in ps], [0, 1, 2])
        with self.assertRaises(RuntimeError):
            self.db.complete_split(sid)
        for p in ps:
            self.db.mark_part_done(p["id"], "1")
        self.db.complete_split(sid)
        self.db.delete_split(sid)
        self.assertEqual(self.db.get_parts(sid), [])
        with self.assertRaises(Exception):  # duplicate split for same job is rejected atomically
            self.db.create_split(job_id=j.id, tenant_id="t", destination_chat_id="d", title="", original_caption="",
                                 split_mode="copy", split_dir="/x", parts=parts)
            self.db.create_split(job_id=j.id, tenant_id="t", destination_chat_id="d", title="", original_caption="",
                                 split_mode="copy", split_dir="/x", parts=parts)
        self.assertEqual(len(self.db._all("SELECT * FROM video_splits")), 1)


if __name__ == "__main__":
    unittest.main()
