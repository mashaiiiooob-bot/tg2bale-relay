import asyncio
import os
import tempfile
import unittest
from pathlib import Path

from tg2bale_relay.errors import VideoProcessingError
from tg2bale_relay.video_split import (
    build_part_caption, copy_is_safe, extract_title, plan_attempts, probe_video,
    reencode_bitrates, run_cmd, split_adaptive, verify_parts,
)
from tests.helpers import FFMPEG, make_video


@unittest.skipUnless(FFMPEG, "ffmpeg not installed")
class VideoTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.src = make_video(Path(cls.tmp.name) / "src.mp4")

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    async def test_probe_and_copy_safety(self):
        info = await probe_video(self.src)
        self.assertTrue(copy_is_safe(info))
        self.assertAlmostEqual(info.duration_seconds, 12, delta=0.5)
        self.assertEqual((info.width, info.height), (320, 240))

    async def test_adaptive_copy_and_reencode_respect_target(self):
        info = await probe_video(self.src)
        for mode in ("copy", "reencode"):
            out = Path(self.tmp.name) / mode
            r = await split_adaptive(input_path=self.src, output_dir=out, info=info, base_parts=3,
                                     target_bytes=250_000, mode=mode, total_timeout=120, max_attempts=4,
                                     max_parts=50, preset="ultrafast")
            self.assertGreaterEqual(len(r.parts), 2)
            self.assertTrue(all(p.stat().st_size <= 250_000 for p in r.parts), mode)
            self.assertEqual(r.mode_used, mode)

    async def test_auto_falls_back_to_reencode_when_copy_cannot_fit(self):
        info = await probe_video(self.src)
        r = await split_adaptive(input_path=self.src, output_dir=Path(self.tmp.name) / "auto", info=info, base_parts=3,
                                 target_bytes=120_000, mode="auto", total_timeout=180, max_attempts=5,
                                 max_parts=50, preset="ultrafast")
        self.assertTrue(all(p.stat().st_size <= 120_000 for p in r.parts))

    async def test_duration_verification_detects_missing_content(self):
        info = await probe_video(self.src)
        r = await split_adaptive(input_path=self.src, output_dir=Path(self.tmp.name) / "v", info=info, base_parts=3,
                                 target_bytes=250_000, mode="copy", total_timeout=120, max_attempts=2,
                                 max_parts=50, preset="ultrafast")
        with self.assertRaises(VideoProcessingError):
            await verify_parts(r.parts[:-1], info.duration_seconds, False, 30)

    async def test_run_cmd_timeout_kills_process(self):
        pidfile = Path(self.tmp.name) / "pid_timeout"
        with self.assertRaises(VideoProcessingError):
            await run_cmd(["sh", "-c", f"echo $$ > {pidfile}; exec sleep 30"], 0.5)
        pid = int(pidfile.read_text())
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)

    async def test_run_cmd_cancellation_kills_process(self):
        pidfile = Path(self.tmp.name) / "pid_cancel"
        task = asyncio.create_task(run_cmd(["sh", "-c", f"echo $$ > {pidfile}; exec sleep 30"], 60))
        await asyncio.sleep(0.5)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        with self.assertRaises(ProcessLookupError):
            os.kill(int(pidfile.read_text()), 0)


class PureTests(unittest.TestCase):
    def test_reencode_bitrate_uses_part_duration_not_total(self):
        # one part of 60 s targeting 47 MiB must get ~5.8 Mbps, not 1/num_parts of that
        v, a = reencode_bitrates(47 * 1024 * 1024, 60.0)
        self.assertTrue(5000 < v + a < 6000, (v, a))
        v2, _ = reencode_bitrates(47 * 1024 * 1024, 600.0)
        self.assertLess(v2, v / 5)

    def test_plan_attempts(self):
        self.assertEqual(plan_attempts("auto", True, 4, 4, 100)[:2], [("copy", 5), ("reencode", 4)])
        self.assertEqual(plan_attempts("auto", False, 4, 3, 100)[0], ("reencode", 4))
        self.assertTrue(all(m == "copy" for m, _ in plan_attempts("copy", True, 4, 4, 100)))
        with self.assertRaises(VideoProcessingError):
            plan_attempts("copy", False, 4, 4, 100)
        self.assertTrue(all(n <= 6 for _, n in plan_attempts("reencode", True, 4, 5, 6)))

    def test_captions(self):
        first = build_part_caption(part_index=0, total_parts=3, title="Clip", original_caption="Hello")
        self.assertEqual(first, "🎬 Clip | Part 1/3\n\nHello")
        later = build_part_caption(part_index=1, total_parts=3, title="Clip", original_caption="Hello")
        self.assertNotIn("Hello", later)
        long = build_part_caption(part_index=0, total_parts=2, title="T" * 500, original_caption="x" * 5000)
        self.assertLessEqual(len(long), 1024)
        self.assertTrue(long.endswith("…"))
        fa = build_part_caption(part_index=0, total_parts=2, title="ویدئو", original_caption="", label_template="قسمت {i} از {n}")
        self.assertIn("قسمت 1 از 2", fa)

    def test_title(self):
        self.assertEqual(extract_title("first line\nsecond", "f.mp4", None), "first line")
        self.assertEqual(extract_title("", "movie.final.mp4", None), "movie.final")
        self.assertEqual(extract_title("", None, None), "Video")


if __name__ == "__main__":
    unittest.main()
