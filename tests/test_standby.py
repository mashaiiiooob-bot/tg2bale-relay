import base64
import json
import os
import unittest
import urllib.error
from unittest.mock import patch

from tg2bale_relay.delivery import DeliveryEngine, TenantRuntime
from tg2bale_relay.errors import TransientError
from tg2bale_relay.models import Job, JobKind

RAW = "https://raw.githubusercontent.com/o/r/main/standby/warroom-state.json"


class Cfg:
    standby_state_url = RAW
    standby_source = "@warroom"


def make_engine():
    return DeliveryEngine.__new__(DeliveryEngine)


def make_job(sid=100, source="@warroom"):
    return Job(id=1, tenant_id="warroom", source=source,
               source_message_id=sid, kind=JobKind.TEXT, payload={})


def make_rt():
    return TenantRuntime(config=Cfg(), bale=None)


class StandbyTests(unittest.IsolatedAsyncioTestCase):
    def test_parse_raw_github(self):
        self.assertEqual(DeliveryEngine._parse_raw_github(RAW),
                         ("o", "r", "main", "standby/warroom-state.json"))
        self.assertIsNone(DeliveryEngine._parse_raw_github("https://example.com/x.json"))

    async def test_already_posted(self):
        eng = make_engine()
        with patch.object(eng, "_fetch_standby_state",
                          return_value=({"last_posted_source_id": 100}, "sha")):
            self.assertTrue(await eng._standby_already_posted(make_job(100), make_rt()))
        with patch.object(eng, "_fetch_standby_state",
                          return_value=({"last_posted_source_id": 99}, "sha")):
            self.assertFalse(await eng._standby_already_posted(make_job(100), make_rt()))

    async def test_other_source_ignored(self):
        # Regression 2027-01-02: another channel routed through the warroom
        # tenant pushed the watermark to 126345 (warroom itself was 31659).
        eng = make_engine()
        other = make_job(126345, source="@some_other_channel")
        with patch.object(eng, "_fetch_standby_state") as fetch:
            self.assertFalse(await eng._standby_already_posted(other, make_rt()))
            fetch.assert_not_called()
        with patch.dict(os.environ, {"GITHUB_TOKEN": "t"}), \
             patch.object(eng, "_fetch_standby_state") as fetch, \
             patch.object(eng, "_api_request") as api:
            await eng._standby_writeback(other, make_rt())
            fetch.assert_not_called()
            api.assert_not_called()

    async def test_doc_source_mismatch_ignored(self):
        # Even without a configured standby_source, the state doc's own
        # "source" field must gate the watermark.
        eng = make_engine()
        rt = make_rt()
        rt.config = type("C", (), {"standby_state_url": RAW, "standby_source": ""})()
        other = make_job(126345, source="@some_other_channel")
        doc = {"source": "@warroom", "last_posted_source_id": 31659}
        with patch.object(eng, "_fetch_standby_state", return_value=(doc, "sha")):
            self.assertFalse(await eng._standby_already_posted(other, rt))
        with patch.dict(os.environ, {"GITHUB_TOKEN": "t"}), \
             patch.object(eng, "_fetch_standby_state", return_value=(doc, "sha")), \
             patch.object(eng, "_api_request") as api:
            await eng._standby_writeback(other, rt)
            api.assert_not_called()

    async def test_check_fails_closed(self):
        eng = make_engine()
        with patch.object(eng, "_fetch_standby_state", side_effect=OSError("down")):
            with self.assertRaises(TransientError):
                await eng._standby_already_posted(make_job(100), make_rt())

    async def test_writeback_raises_only(self):
        eng = make_engine()
        puts = []
        def fake_api(url, method="GET", payload=None):
            puts.append((url, method, payload))
            return {}
        with patch.dict(os.environ, {"GITHUB_TOKEN": "t"}), \
             patch.object(eng, "_fetch_standby_state",
                          return_value=({"source": "@warroom", "last_posted_source_id": 90}, "sha1")), \
             patch.object(eng, "_api_request", side_effect=fake_api):
            await eng._standby_writeback(make_job(100), make_rt())
        self.assertEqual(len(puts), 1)
        doc = json.loads(base64.b64decode(puts[0][2]["content"]))
        self.assertEqual(doc["last_posted_source_id"], 100)
        self.assertEqual(doc["source"], "@warroom")
        self.assertEqual(puts[0][2]["sha"], "sha1")

    async def test_writeback_noop_when_ahead(self):
        eng = make_engine()
        with patch.dict(os.environ, {"GITHUB_TOKEN": "t"}), \
             patch.object(eng, "_fetch_standby_state",
                          return_value=({"last_posted_source_id": 101}, "sha")), \
             patch.object(eng, "_api_request") as api:
            await eng._standby_writeback(make_job(100), make_rt())
        api.assert_not_called()

    async def test_writeback_retries_on_409(self):
        eng = make_engine()
        calls = {"n": 0}
        def fake_api(url, method="GET", payload=None):
            calls["n"] += 1
            if calls["n"] == 1:
                raise urllib.error.HTTPError(url, 409, "conflict", None, None)
            return {}
        with patch.dict(os.environ, {"GITHUB_TOKEN": "t"}), \
             patch.object(eng, "_fetch_standby_state",
                          side_effect=lambda rt: ({"last_posted_source_id": 90}, "sha")), \
             patch.object(eng, "_api_request", side_effect=fake_api):
            await eng._standby_writeback(make_job(100), make_rt())
        self.assertEqual(calls["n"], 2)


if __name__ == "__main__":
    unittest.main()
