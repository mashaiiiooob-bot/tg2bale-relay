"""FFmpeg probing, splitting (stream-copy / re-encode), adaptive retries and verification."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import os
import shutil
import signal
import time
from dataclasses import dataclass
from pathlib import Path

from .errors import VideoProcessingError
from .status import ffmpeg_progress

logger = logging.getLogger(__name__)

MP4_COPY_VIDEO = {"h264", "hevc"}
MP4_COPY_AUDIO = {"aac", "mp3"}


@dataclass
class VideoInfo:
    duration_seconds: float | None
    bit_rate: int | None
    width: int | None
    height: int | None
    video_codec: str | None
    audio_codec: str | None
    has_video: bool
    has_audio: bool
    title: str | None
    size_bytes: int


@dataclass
class SplitResult:
    parts: list[Path]
    mode_used: str
    num_parts: int
    infos: list[VideoInfo]


# ---------------------------------------------------------------- subprocess
async def run_cmd(cmd: list[str], timeout: float) -> tuple[int, str, str]:
    """Run a subprocess while optionally forwarding FFmpeg progress."""
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=True,
    )

    report = ffmpeg_progress.get()

    async def read_stdout() -> str:
        chunks: list[str] = []
        while True:
            raw = await proc.stdout.readline()
            if not raw:
                break
            line = raw.decode(errors="replace")
            chunks.append(line)

            key, sep, value = line.strip().partition("=")
            if sep and key in ("out_time_us", "out_time_ms") and report:
                try:
                    seconds = max(0.0, float(value) / 1_000_000)
                    report(seconds)
                except (ValueError, TypeError):
                    pass
                except Exception:
                    logger.debug("FFmpeg progress callback failed", exc_info=True)
        return "".join(chunks)

    async def read_stderr() -> str:
        return (await proc.stderr.read()).decode(errors="replace")

    stdout_task = asyncio.create_task(read_stdout())
    stderr_task = asyncio.create_task(read_stderr())

    try:
        await asyncio.wait_for(proc.wait(), timeout=max(1.0, timeout))
        stdout, stderr = await asyncio.gather(stdout_task, stderr_task)
    except asyncio.TimeoutError:
        await _terminate(proc)
        await asyncio.gather(stdout_task, stderr_task, return_exceptions=True)
        raise VideoProcessingError(
            f"{Path(cmd[0]).name} timed out after {timeout:.0f}s"
        ) from None
    except BaseException:
        await _terminate(proc)
        await asyncio.gather(stdout_task, stderr_task, return_exceptions=True)
        raise

    return proc.returncode or 0, stdout, stderr


async def _terminate(proc: asyncio.subprocess.Process) -> None:
    if proc.returncode is None:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            try:
                proc.kill()
            except ProcessLookupError:
                pass
    try:
        await asyncio.shield(asyncio.wait_for(proc.wait(), timeout=10))
    except (asyncio.TimeoutError, ProcessLookupError):
        pass


# --------------------------------------------------------------------- probe
def _positive_float(*candidates: object) -> float | None:
    for c in candidates:
        try:
            v = float(c)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            continue
        if v > 0:
            return v
    return None


async def probe_video(path: Path, timeout: float = 120.0) -> VideoInfo:
    code, out, err = await run_cmd(
        ["ffprobe", "-v", "error", "-print_format", "json", "-show_format", "-show_streams", str(path)],
        timeout,
    )
    if code != 0:
        raise VideoProcessingError(f"ffprobe failed (code {code}): {err[:300]}")
    try:
        data = json.loads(out)
    except json.JSONDecodeError as exc:
        raise VideoProcessingError(f"ffprobe returned invalid JSON: {exc}") from exc
    fmt = data.get("format") or {}
    streams = data.get("streams") or []
    video = next((s for s in streams if s.get("codec_type") == "video" and not (s.get("disposition") or {}).get("attached_pic")), None)
    audio = next((s for s in streams if s.get("codec_type") == "audio"), None)
    bit_rate = _positive_float(fmt.get("bit_rate"), (video or {}).get("bit_rate"))
    return VideoInfo(
        duration_seconds=_positive_float(fmt.get("duration"), (video or {}).get("duration")),
        bit_rate=int(bit_rate) if bit_rate else None,
        width=(video or {}).get("width"),
        height=(video or {}).get("height"),
        video_codec=(video or {}).get("codec_name"),
        audio_codec=(audio or {}).get("codec_name"),
        has_video=video is not None,
        has_audio=audio is not None,
        title=(fmt.get("tags") or {}).get("title"),
        size_bytes=path.stat().st_size,
    )


def copy_is_safe(info: VideoInfo) -> bool:
    """Stream copy into MP4 is only safe for H.264/HEVC video and AAC/MP3 (or no) audio."""
    return (
        info.has_video
        and info.video_codec in MP4_COPY_VIDEO
        and (not info.has_audio or info.audio_codec in MP4_COPY_AUDIO)
    )


# ------------------------------------------------------------------ splitting
def _clean_dir(output_dir: Path) -> None:
    if output_dir.exists():
        for entry in output_dir.iterdir():
            if entry.is_dir():
                shutil.rmtree(entry, ignore_errors=True)
            else:
                entry.unlink(missing_ok=True)
    output_dir.mkdir(parents=True, exist_ok=True)


def _collect(output_dir: Path) -> list[Path]:
    return sorted(output_dir.glob("part_*.mp4"))


async def split_stream_copy(
    input_path: Path, output_dir: Path, num_parts: int, duration: float, timeout: float
) -> list[Path]:
    segment_time = duration / num_parts
    cmd = [
        "ffmpeg", "-nostdin", "-y", "-hide_banner", "-loglevel", "error",
        "-progress", "pipe:1", "-nostats",
        "-i", str(input_path),
        "-map", "0:v:0", "-map", "0:a?", "-sn", "-dn",
        "-c", "copy",
        "-f", "segment", "-segment_time", f"{segment_time:.3f}",
        "-segment_format", "mp4", "-segment_format_options", "movflags=+faststart",
        "-reset_timestamps", "1",
        str(output_dir / "part_%04d.mp4"),
    ]
    code, _out, err = await run_cmd(cmd, timeout)
    if code != 0:
        raise VideoProcessingError(f"stream-copy split failed: {err[:400]}")
    return _collect(output_dir)


def reencode_bitrates(target_bytes: int, segment_seconds: float) -> tuple[int, int]:
    """Return (video_kbps, audio_kbps) so one part of segment_seconds fits target_bytes.

    The budget is per PART duration (not the whole video) and keeps 12% headroom
    for container overhead and rate-control drift.
    """
    if segment_seconds <= 0:
        raise VideoProcessingError(f"invalid segment duration {segment_seconds}")
    total_kbps = int(target_bytes * 8 * 0.88 / segment_seconds / 1000)
    total_kbps = max(120, total_kbps)
    audio_kbps = 128 if total_kbps > 600 else 64 if total_kbps > 250 else 32
    video_kbps = max(60, total_kbps - audio_kbps - 16)
    return video_kbps, audio_kbps


async def split_reencode(
    input_path: Path,
    output_dir: Path,
    num_parts: int,
    duration: float,
    target_bytes: int,
    timeout: float,
    preset: str,
    height: int | None,
) -> list[Path]:
    segment_time = duration / num_parts
    v_kbps, a_kbps = reencode_bitrates(target_bytes, segment_time)
    vf: list[str] = []
    if height and v_kbps < 150 and height > 360:
        vf = ["-vf", "scale=-2:360"]
    elif height and v_kbps < 400 and height > 480:
        vf = ["-vf", "scale=-2:480"]
    cmd = [
        "ffmpeg", "-nostdin", "-y", "-hide_banner", "-loglevel", "error",
        "-progress", "pipe:1", "-nostats",
        "-i", str(input_path),
        "-map", "0:v:0", "-map", "0:a?", "-sn", "-dn",
        *vf,
        "-c:v", "libx264", "-preset", preset, "-pix_fmt", "yuv420p",
        "-b:v", f"{v_kbps}k", "-maxrate", f"{int(v_kbps * 1.1)}k", "-bufsize", f"{v_kbps}k",
        "-c:a", "aac", "-b:a", f"{a_kbps}k",
        "-force_key_frames", f"expr:gte(t,n_forced*{segment_time:.3f})", "-sc_threshold", "0",
        "-f", "segment", "-segment_time", f"{segment_time:.3f}",
        "-segment_format", "mp4", "-segment_format_options", "movflags=+faststart",
        "-reset_timestamps", "1",
        str(output_dir / "part_%04d.mp4"),
    ]
    code, _out, err = await run_cmd(cmd, timeout)
    if code != 0:
        raise VideoProcessingError(f"re-encode split failed: {err[:400]}")
    return _collect(output_dir)


def check_part_sizes(parts: list[Path], target_bytes: int) -> None:
    if len(parts) < 2:
        raise VideoProcessingError(f"split produced {len(parts)} part(s); need at least 2")
    for part in parts:
        size = part.stat().st_size
        if size == 0:
            raise VideoProcessingError(f"empty part {part.name}")
        if size > target_bytes:
            raise VideoProcessingError(f"part {part.name} is {size} bytes > target {target_bytes}")


async def split_once(
    *,
    input_path: Path,
    output_dir: Path,
    mode: str,
    num_parts: int,
    duration: float,
    target_bytes: int,
    timeout: float,
    preset: str = "veryfast",
    height: int | None = None,
) -> list[Path]:
    """One exact split attempt (mode is 'copy' or 'reencode'); validates part sizes."""
    _clean_dir(output_dir)
    if mode == "copy":
        parts = await split_stream_copy(input_path, output_dir, num_parts, duration, timeout)
    elif mode == "reencode":
        parts = await split_reencode(
            input_path, output_dir, num_parts, duration, target_bytes, timeout, preset, height
        )
    else:
        raise ValueError(f"invalid split mode {mode!r}")
    check_part_sizes(parts, target_bytes)
    return parts


def plan_attempts(
    mode: str, copy_ok: bool, base_parts: int, max_attempts: int, max_parts: int
) -> list[tuple[str, int]]:
    """Prefer fast stream-copy attempts; re-encode only as a fallback."""
    if mode not in {"auto", "copy", "reencode"}:
        raise ValueError(f"invalid split mode {mode!r}")
    if mode == "copy" and not copy_ok:
        raise VideoProcessingError(
            "VIDEO_SPLIT_MODE=copy but source codecs are not MP4 copy-safe"
        )

    plan: list[tuple[str, int]] = []

    def add(split_mode: str, factor: float) -> None:
        count = min(max_parts, max(2, math.ceil(base_parts * factor)))
        item = (split_mode, count)
        if item not in plan:
            plan.append(item)

    if mode in ("auto", "copy") and copy_ok:
        factors = (1.08,) if mode == "auto" else (1.08, 1.25, 1.5, 2.0, 3.0)
        for factor in factors:
            add("copy", factor)

    if mode in ("auto", "reencode"):
        for factor in (1.0, 1.25, 1.5, 2.0, 3.0):
            add("reencode", factor)

    return plan[:max_attempts]


async def split_adaptive(
    *,
    input_path: Path,
    output_dir: Path,
    info: VideoInfo,
    base_parts: int,
    target_bytes: int,
    mode: str,
    total_timeout: float,
    max_attempts: int,
    max_parts: int,
    preset: str,
    verify_decode: bool = False,
) -> SplitResult:
    if not info.duration_seconds:
        raise VideoProcessingError("unknown duration; cannot split")
    deadline = time.monotonic() + total_timeout
    plan = plan_attempts(mode, copy_is_safe(info), base_parts, max_attempts, max_parts)
    last: Exception | None = None
    for attempt, (m, n) in enumerate(plan, 1):
        remaining = deadline - time.monotonic()
        if remaining < 5:
            break
        attempt_started = time.monotonic()
        try:
            parts = await split_once(
                input_path=input_path, output_dir=output_dir, mode=m, num_parts=n,
                duration=info.duration_seconds, target_bytes=target_bytes,
                timeout=remaining, preset=preset, height=info.height,
            )
            infos = await verify_parts(parts, info.duration_seconds, verify_decode, max(5.0, deadline - time.monotonic()))
            logger.info("split ok: mode=%s parts=%d attempt=%d/%d elapsed=%.1fs", m, len(parts), attempt, len(plan), time.monotonic() - attempt_started)
            return SplitResult(parts=parts, mode_used=m, num_parts=len(parts), infos=infos)
        except VideoProcessingError as exc:
            last = exc
            logger.warning("split attempt %d/%d (mode=%s parts=%d elapsed=%.1fs) failed: %s", attempt, len(plan), m, n, time.monotonic() - attempt_started, exc)
    raise VideoProcessingError(f"adaptive split failed after {len(plan)} planned attempt(s): {last}")


# --------------------------------------------------------------- verification
async def verify_part_playable(path: Path, timeout: float = 60.0, decode: bool = False) -> VideoInfo:
    info = await probe_video(path, timeout)
    if not info.has_video or not info.width or not info.height:
        raise VideoProcessingError(f"{path.name}: no valid video stream")
    if not info.duration_seconds:
        raise VideoProcessingError(f"{path.name}: invalid duration")
    if decode:
        code, _o, err = await run_cmd(
            ["ffmpeg", "-nostdin", "-v", "error", "-i", str(path), "-f", "null", "-"], max(timeout, 300)
        )
        if code != 0 or err.strip():
            raise VideoProcessingError(f"{path.name}: decode errors: {err[:200]}")
    return info


async def verify_parts(parts: list[Path], source_duration: float, decode: bool, timeout: float) -> list[VideoInfo]:
    infos = [await verify_part_playable(p, min(60.0, timeout), decode) for p in parts]
    total = sum(i.duration_seconds or 0 for i in infos)
    tolerance = max(2.0, source_duration * 0.03, 0.5 * len(parts))
    if abs(total - source_duration) > tolerance:
        raise VideoProcessingError(
            f"part durations sum to {total:.1f}s but source is {source_duration:.1f}s (tolerance {tolerance:.1f}s)"
        )
    return infos


def sha256_file(path: Path, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while block := fh.read(chunk):
            h.update(block)
    return h.hexdigest()


def check_disk_space(path: Path, required_bytes: int) -> None:
    path.mkdir(parents=True, exist_ok=True)
    free = shutil.disk_usage(path).free
    if free < required_bytes:
        raise VideoProcessingError(f"insufficient disk space: need {required_bytes}, free {free} at {path}")


# -------------------------------------------------------------------- captions
def build_part_caption(
    *, part_index: int, total_parts: int, title: str, original_caption: str,
    label_template: str = "Part {i}/{n}", max_length: int = 1024,
) -> str:
    """Header on every part; original caption only on the first part, truncated to fit."""
    label = label_template.format(i=part_index + 1, n=total_parts)
    title = " ".join((title or "").split())[: max(0, min(100, max_length // 2 - len(label) - 6))]
    header = f"🎬 {title} | {label}" if title else f"🎬 {label}"
    if part_index != 0 or not original_caption.strip():
        return header[:max_length]
    body = original_caption.strip()
    room = max_length - len(header) - 2
    if room < 30:
        return header[:max_length]
    if len(body) > room:
        body = body[: room - 1].rstrip() + "…"
    return f"{header}\n\n{body}"


def extract_title(caption: str | None, file_name: str | None, info: VideoInfo | None) -> str:
    def clean(text: str) -> str:
        return "".join(ch for ch in text if ch == "\t" or (ch >= " " and ch not in "\x7f\x80\x9f")).strip()[:100]

    candidates: list[str] = []
    if info and info.title:
        candidates.append(info.title)
    if caption and caption.strip():
        candidates.append(caption.strip().split("\n", 1)[0])
    if file_name:
        candidates.append(Path(file_name).stem)
    for c in candidates:
        if cleaned := clean(c):
            return cleaned
    return "Video"


async def remux_to_mp4(input_path: Path, output_dir: Path, timeout: float = 600.0) -> Path:
    """Normalise a non-MP4 video to MP4 (stream copy, transcode fallback) so it can be
    delivered as video or split instead of being downgraded to a document that fails size limits.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    out = output_dir / (input_path.stem[:100] + ".mp4")
    out.unlink(missing_ok=True)
    common = [
        "ffmpeg", "-nostdin", "-y", "-hide_banner", "-loglevel", "error",
        "-i", str(input_path), "-map", "0:v:0", "-map", "0:a?", "-dn", "-sn",
    ]
    code, _o, err = await run_cmd(
        [*common, "-c", "copy", "-movflags", "+faststart", str(out)], timeout
    )
    if code != 0 or not out.is_file() or out.stat().st_size == 0:
        out.unlink(missing_ok=True)
        code2, _o2, err2 = await run_cmd(
            [*common, "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
             "-c:a", "aac", "-b:a", "128k", "-movflags", "+faststart", str(out)],
            timeout,
        )
        if code2 != 0 or not out.is_file() or out.stat().st_size == 0:
            raise VideoProcessingError(f"remux/transcode to mp4 failed: {(err or err2)[:400]}")
    info = await probe_video(out, min(timeout, 120))
    if not info.has_video or not info.duration_seconds:
        out.unlink(missing_ok=True)
        raise VideoProcessingError("remuxed mp4 has no usable video stream")
    return out
