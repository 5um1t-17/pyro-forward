from __future__ import annotations

import asyncio
import logging
import math
import os
import random
import shutil
import subprocess

log = logging.getLogger("tgtransfer.telegram.thumbnails")
_SHARPNESS_SAMPLE_COUNT = 5
_SHARPNESS_SAMPLE_SIZE = 160


def ffmpeg_executable() -> str | None:
    installed = shutil.which("ffmpeg")
    if installed:
        return installed
    try:
        from imageio_ffmpeg import get_ffmpeg_exe

        return get_ffmpeg_exe()
    except (ImportError, RuntimeError, OSError):
        log.warning("FFmpeg unavailable; install the project requirements to enable thumbnails")
        return None


def ffprobe_executable() -> str | None:
    installed = shutil.which("ffprobe")
    if installed:
        return installed
    ffmpeg = shutil.which("ffmpeg")
    if ffmpeg:
        suffix = os.path.splitext(ffmpeg)[1]
        sibling = os.path.join(os.path.dirname(ffmpeg), f"ffprobe{suffix}")
        if os.path.isfile(sibling):
            return sibling
    return None


async def _probe_video_duration(source: str) -> float | None:
    executable = ffprobe_executable()
    if not executable:
        return None
    process = None
    try:
        process = await asyncio.create_subprocess_exec(
            executable,
            "-v", "error",
            "-show_entries", "format=duration",
            "-of", "default=noprint_wrappers=1:nokey=1",
            source,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        )
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=15)
        if process.returncode == 0:
            duration = float(stdout.decode().strip())
            if math.isfinite(duration) and duration > 0:
                return duration
        log.warning("Video duration probe failed: %s", stderr.decode(errors="replace")[-500:])
    except (OSError, ValueError, asyncio.TimeoutError):
        log.warning("Video duration probe failed or timed out", exc_info=True)
    finally:
        if process is not None and process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.communicate()
    return None


async def _render_thumbnail(
    source: str, destination: str, *, seek_seconds: float | None = None, best: bool = False
) -> str | None:
    executable = ffmpeg_executable()
    if not executable:
        return None
    os.makedirs(os.path.dirname(destination) or ".", exist_ok=True)
    process = None
    success = False
    arguments = [
        executable, "-hide_banner", "-loglevel", "error", "-nostdin", "-y",
    ]
    if seek_seconds is not None:
        arguments.extend(["-ss", f"{seek_seconds:.3f}"])
    arguments.extend(["-i", source, "-map", "0:v:0", "-frames:v", "1", "-an"])
    video_filter = "scale=320:320:force_original_aspect_ratio=decrease,setsar=1"
    if best:
        video_filter = f"thumbnail=30,{video_filter}"
    arguments.extend([
        "-vf", video_filter,
        "-c:v", "mjpeg", "-q:v", "5", "-update", "1", destination,
    ])
    try:
        process = await asyncio.create_subprocess_exec(
            *arguments,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        )
        _, stderr = await asyncio.wait_for(process.communicate(), timeout=60)
        if process.returncode == 0 and os.path.isfile(destination):
            size = os.path.getsize(destination)
            if 0 < size < 200 * 1024:
                success = True
                return destination
        log.warning("Thumbnail conversion failed: %s", stderr.decode(errors="replace")[-500:])
    except (OSError, asyncio.TimeoutError):
        log.warning("Thumbnail conversion failed or timed out", exc_info=True)
    finally:
        if process is not None and process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.communicate()
        if not success:
            try:
                os.remove(destination)
            except FileNotFoundError:
                pass
    return None


def _sharpness_score(frame: bytes) -> float | None:
    width = _SHARPNESS_SAMPLE_SIZE
    height = _SHARPNESS_SAMPLE_SIZE
    if len(frame) != width * height:
        return None

    total = 0
    total_squared = 0
    count = (width - 2) * (height - 2)
    for y in range(1, height - 1):
        row = y * width
        for x in range(1, width - 1):
            index = row + x
            laplacian = (
                4 * frame[index]
                - frame[index - 1]
                - frame[index + 1]
                - frame[index - width]
                - frame[index + width]
            )
            total += laplacian
            total_squared += laplacian * laplacian
    mean = total / count
    return total_squared / count - mean * mean


async def _sample_frame_sharpness(source: str, seek_seconds: float) -> float | None:
    executable = ffmpeg_executable()
    if not executable:
        return None
    process = None
    try:
        process = await asyncio.create_subprocess_exec(
            executable,
            "-hide_banner", "-loglevel", "error", "-nostdin",
            "-ss", f"{seek_seconds:.3f}", "-i", source,
            "-map", "0:v:0", "-frames:v", "1",
            "-vf",
            "scale=160:160:force_original_aspect_ratio=decrease,"
            "pad=160:160:(ow-iw)/2:(oh-ih)/2,setsar=1,format=gray",
            "-f", "rawvideo", "-pix_fmt", "gray", "pipe:1",
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        )
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=20)
        if process.returncode == 0:
            return _sharpness_score(stdout)
        log.debug("Frame sharpness sampling failed: %s", stderr.decode(errors="replace")[-500:])
    except (OSError, asyncio.TimeoutError):
        log.debug("Frame sharpness sampling failed or timed out", exc_info=True)
    finally:
        if process is not None and process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.communicate()
    return None


async def render_thumbnail(source: str, destination: str) -> str | None:
    """Render the first video frame as a JPEG suitable for Telegram."""
    return await _render_thumbnail(source, destination)


async def is_blank_thumbnail(source: str) -> bool:
    """Reject near-uniform black/white previews so preserve mode can fall back."""
    executable = ffmpeg_executable()
    if not executable:
        return False
    process = None
    try:
        process = await asyncio.create_subprocess_exec(
            executable,
            "-hide_banner", "-loglevel", "error", "-nostdin",
            "-i", source, "-map", "0:v:0", "-frames:v", "1",
            "-vf", "scale=160:160:force_original_aspect_ratio=decrease,"
                  "pad=160:160:(ow-iw)/2:(oh-ih)/2,setsar=1,format=gray",
            "-f", "rawvideo", "-pix_fmt", "gray", "pipe:1",
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        )
        stdout, _ = await asyncio.wait_for(process.communicate(), timeout=15)
        if process.returncode != 0 or len(stdout) != 160 * 160:
            return False
        mean = sum(stdout) / len(stdout)
        variance = sum((pixel - mean) ** 2 for pixel in stdout) / len(stdout)
        sharpness = _sharpness_score(stdout) or 0.0
        return variance < 3.0 and sharpness < 1.0 and (mean < 18 or mean > 238)
    except (OSError, asyncio.TimeoutError):
        log.debug("Could not inspect source thumbnail quality", exc_info=True)
        return False
    finally:
        if process is not None and process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.communicate()


async def render_best_thumbnail(
    source: str, destination: str, duration: float
) -> str | None:
    """Choose the sharpest frame among randomly sampled video positions."""
    if duration <= 0 or not math.isfinite(duration):
        probed_duration = await _probe_video_duration(source)
        if probed_duration is not None:
            duration = probed_duration
    if duration <= 0 or not math.isfinite(duration):
        log.warning("Video duration unavailable; using the first frame for thumbnail")
        return await render_thumbnail(source, destination)

    last_sample_time = max(0.0, duration - 0.1)
    best_time = None
    best_score = -1.0
    for _ in range(_SHARPNESS_SAMPLE_COUNT):
        seek_seconds = random.uniform(0.0, last_sample_time)
        score = await _sample_frame_sharpness(source, seek_seconds)
        if score is not None and score > best_score:
            best_time = seek_seconds
            best_score = score
    if best_time is not None:
        result = await _render_thumbnail(source, destination, seek_seconds=best_time)
        if result:
            return result
        log.warning("Best-frame thumbnail render failed; falling back to the first frame")
        return await render_thumbnail(source, destination)

    window_seconds = min(1.0, duration)
    seek_seconds = random.uniform(0.0, max(0.0, duration - window_seconds))
    result = await _render_thumbnail(
        source, destination, seek_seconds=seek_seconds, best=True
    )
    if result:
        return result
    log.warning("Sampled thumbnail render failed; falling back to the first frame")
    return await render_thumbnail(source, destination)
