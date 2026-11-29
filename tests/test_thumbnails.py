from __future__ import annotations

import asyncio
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pyrogram import enums

from tgtransfer.telegram import thumbnails
from tgtransfer.telegram.pyrogram_gateway import PyrogramGateway
from tgtransfer.transfer.captions import CaptionResult
from tgtransfer.transfer.engine import TransferEngine
from tgtransfer.transfer.models import MediaKind, RunRecord
from tests.conftest import FakeGateway, FakeProvider, FakeSink, make_config, message


@pytest.mark.asyncio
async def test_album_caption_parse_mode_is_scoped_to_each_item(settings):
    """One formatted source caption must not alter a plain album caption."""
    client = SimpleNamespace(
        send_media_group=AsyncMock(return_value=[SimpleNamespace(id=901), SimpleNamespace(id=902)]),
    )
    gateway = PyrogramGateway(client, "acc-1", settings)
    first = message(1, kind=MediaKind.PHOTO)
    second = message(2, kind=MediaKind.PHOTO)

    delivered = await gateway.upload_media_group(
        -2002,
        ["first.jpg", "second.jpg"],
        [first, second],
        [
            CaptionResult(text="<b>formatted</b>", parse_mode="html"),
            CaptionResult(text="literal <tag>"),
        ],
    )

    assert delivered == [901, 902]
    sent_media = client.send_media_group.await_args.args[1]
    assert sent_media[0].parse_mode is enums.ParseMode.HTML
    assert sent_media[1].parse_mode is None


async def run_ffmpeg(executable, *args):
    process = await asyncio.create_subprocess_exec(
        executable, '-hide_banner', '-loglevel', 'error', '-y', *map(str, args),
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=20)
    assert process.returncode == 0, stderr.decode(errors='replace')
    return stdout


@pytest.fixture
def bundled_ffmpeg(monkeypatch):
    monkeypatch.setattr(thumbnails.shutil, 'which', lambda _name: None)
    executable = thumbnails.ffmpeg_executable()
    assert executable and os.path.isfile(executable)
    return executable


@pytest.mark.asyncio
async def test_fallback_extracts_actual_first_frame_of_short_video(settings, bundled_ffmpeg):
    root = Path(settings.download_dir)
    root.mkdir(parents=True)
    # A 0.2 second video: first frame red, second frame blue. Seeking to one
    # second would fail, and selecting a later frame would produce blue.
    raw = root / 'frames.rgb'
    raw.write_bytes(bytes([255, 0, 0]) * 32 * 64 + bytes([0, 0, 255]) * 32 * 64)
    video = root / 'short.mkv'
    await run_ffmpeg(bundled_ffmpeg, '-f', 'rawvideo', '-pixel_format', 'rgb24',
        '-video_size', '32x64', '-framerate', '10', '-i', raw, '-c:v', 'ffv1', video)
    gateway = PyrogramGateway(SimpleNamespace(), 'acc-1', settings)
    target = root / 'thumb.jpg'
    assert await gateway.generate_thumbnail(str(video), str(target)) == str(target)
    assert target.read_bytes().startswith(b'\xff\xd8')
    assert 0 < target.stat().st_size < 200 * 1024
    pixels = await run_ffmpeg(bundled_ffmpeg, '-i', target, '-f', 'rawvideo', '-pix_fmt', 'rgb24', '-')
    assert len(pixels) == 160 * 320 * 3
    assert pixels[0] > 200 and pixels[1] < 30 and pixels[2] < 30


@pytest.mark.asyncio
async def test_random_best_thumbnail_samples_late_video_segment(
    settings, bundled_ffmpeg, monkeypatch
):
    root = Path(settings.download_dir)
    root.mkdir(parents=True)
    raw = root / 'best-frames.rgb'
    raw.write_bytes(
        bytes([255, 0, 0]) * 32 * 64 * 120
        + bytes([0, 0, 255]) * 32 * 64 * 120
    )
    video = root / 'best-frame.mkv'
    await run_ffmpeg(
        bundled_ffmpeg, '-f', 'rawvideo', '-pixel_format', 'rgb24',
        '-video_size', '32x64', '-framerate', '30', '-i', raw,
        '-c:v', 'ffv1', video,
    )
    monkeypatch.setattr(thumbnails.random, 'uniform', lambda _start, end: end)
    target = root / 'best-thumb.jpg'
    assert await thumbnails.render_best_thumbnail(str(video), str(target), 8.0) == str(target)
    pixels = await run_ffmpeg(
        bundled_ffmpeg, '-i', target, '-f', 'rawvideo', '-pix_fmt', 'rgb24', '-'
    )
    assert pixels[2] > pixels[0] * 2


@pytest.mark.asyncio
async def test_random_best_thumbnail_probes_duration_when_metadata_is_missing(monkeypatch):
    process = SimpleNamespace(
        returncode=0,
        communicate=AsyncMock(return_value=(b'8.5\n', b'')),
    )
    create_process = AsyncMock(return_value=process)
    monkeypatch.setattr(thumbnails, 'ffprobe_executable', lambda: 'ffprobe')
    monkeypatch.setattr(thumbnails.asyncio, 'create_subprocess_exec', create_process)
    renderer = AsyncMock(return_value='thumb.jpg')
    monkeypatch.setattr(thumbnails, '_render_thumbnail', renderer)
    monkeypatch.setattr(thumbnails, '_sample_frame_sharpness', AsyncMock(return_value=10.0))
    monkeypatch.setattr(thumbnails.random, 'uniform', lambda _start, end: end)

    assert await thumbnails.render_best_thumbnail('video.mp4', 'thumb.jpg', 0) == 'thumb.jpg'
    assert renderer.await_args.kwargs == {'seek_seconds': 8.4}


@pytest.mark.asyncio
async def test_random_best_thumbnail_selects_sharpest_sample(monkeypatch):
    sharpness = AsyncMock(side_effect=[1.0, 3.0, 2.0, 8.0, 4.0])
    renderer = AsyncMock(return_value='thumb.jpg')
    monkeypatch.setattr(thumbnails, '_sample_frame_sharpness', sharpness)
    monkeypatch.setattr(thumbnails, '_render_thumbnail', renderer)
    sample_times = iter([1.0, 2.0, 3.0, 4.0, 5.0])
    monkeypatch.setattr(thumbnails.random, 'uniform', lambda _start, _end: next(sample_times))

    assert await thumbnails.render_best_thumbnail('video.mp4', 'thumb.jpg', 10.0) == 'thumb.jpg'
    assert renderer.await_args.kwargs == {'seek_seconds': 4.0}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'scores, expected_kwargs',
    [
        ([1.0] * 5, {'seek_seconds': 4.0}),
        ([None] * 5, {'seek_seconds': 4.0, 'best': True}),
    ],
)
async def test_best_thumbnail_falls_back_to_first_frame_when_render_fails(
    monkeypatch, scores, expected_kwargs
):
    renderer = AsyncMock(side_effect=[None, 'thumb.jpg'])
    monkeypatch.setattr(
        thumbnails, '_sample_frame_sharpness', AsyncMock(side_effect=scores)
    )
    monkeypatch.setattr(thumbnails, '_render_thumbnail', renderer)
    monkeypatch.setattr(thumbnails.random, 'uniform', lambda _start, _end: 4.0)

    assert await thumbnails.render_best_thumbnail('video.mp4', 'thumb.jpg', 10.0) == 'thumb.jpg'
    assert renderer.await_count == 2
    assert renderer.await_args_list[0].kwargs == expected_kwargs
    assert renderer.await_args_list[1].kwargs == {}


@pytest.mark.asyncio
async def test_source_cover_is_normalized_and_used_as_video_cover(settings, bundled_ffmpeg):
    root = Path(settings.download_dir)
    root.mkdir(parents=True)
    source = root / 'source.jpg'
    await run_ffmpeg(bundled_ffmpeg, '-f', 'lavfi', '-i', 'color=c=green:s=640x1280',
        '-frames:v', '1', '-update', '1', source)
    async def download(_file_id, *, file_name):
        Path(file_name).write_bytes(source.read_bytes())
        return file_name
    client = SimpleNamespace(download_media=AsyncMock(side_effect=download),
        send_video=AsyncMock(return_value=SimpleNamespace(id=901)))
    gateway = PyrogramGateway(client, 'acc-1', settings)
    item = message(1, kind=MediaKind.VIDEO, file_size=1)
    item.raw = SimpleNamespace(video=SimpleNamespace(cover=SimpleNamespace(file_id='cover'), thumbs=[]))
    target = root / 'thumb.jpg'
    assert await gateway.download_cover(item, str(target)) == str(target)
    assert not Path(str(target) + '.source').exists()
    pixels = await run_ffmpeg(bundled_ffmpeg, '-i', target, '-f', 'rawvideo', '-pix_fmt', 'rgb24', '-')
    assert len(pixels) == 160 * 320 * 3
    await gateway.upload_media(-2002, str(root / 'video.mp4'), item, CaptionResult(), thumb_path=str(target))
    assert client.send_video.call_args.kwargs['thumb'] == str(target)
    assert client.send_video.call_args.kwargs['cover'] == str(target)


@pytest.mark.asyncio
async def test_bad_source_cover_allows_normal_thumbnail_fallback(settings, bundled_ffmpeg):
    root = Path(settings.download_dir)
    root.mkdir(parents=True)
    source = root / 'source.jpg'
    await run_ffmpeg(bundled_ffmpeg, '-f', 'lavfi', '-i', 'color=c=green:s=640x480',
        '-frames:v', '1', '-update', '1', source)
    async def download(file_id, *, file_name):
        Path(file_name).write_bytes(b'invalid image' if file_id == 'bad-cover' else source.read_bytes())
        return file_name
    client = SimpleNamespace(download_media=AsyncMock(side_effect=download))
    gateway = PyrogramGateway(client, 'acc-1', settings)
    item = message(1, kind=MediaKind.VIDEO, file_size=1)
    item.raw = SimpleNamespace(video=SimpleNamespace(cover=SimpleNamespace(file_id='bad-cover'),
        thumbs=[SimpleNamespace(file_id='thumb', width=320, height=240)]))
    target = root / 'thumb.jpg'
    assert await gateway.download_cover(item, str(target)) is None
    assert await gateway.download_thumbnail(item, str(target)) == str(target)
    assert target.read_bytes().startswith(b'\xff\xd8')
    assert not Path(str(target) + '.source').exists()


@pytest.mark.asyncio
@pytest.mark.parametrize('cover_result, thumb_result, preserve, generate, expected', [
    ('valid', 'valid', True, True, ['cover']),
    ('missing', 'valid', True, True, ['cover', 'thumb']),
    ('error', 'valid', True, True, ['cover', 'thumb']),
    ('empty', 'error', True, True, ['cover', 'thumb', 'generate']),
    ('missing', 'missing', True, True, ['cover', 'thumb', 'generate']),
    ('missing', 'missing', False, True, ['generate']),
    ('missing', 'missing', False, False, []),
])
async def test_thumbnail_priority_fallback_and_upload(settings, repos, cover_result, thumb_result, preserve, generate, expected):
    calls = []
    uploaded = []
    class Gateway(FakeGateway):
        async def result(self, label, value, path):
            calls.append(label)
            if value == 'error':
                raise OSError('source image unavailable')
            if value == 'missing':
                return None
            Path(path).write_bytes(b'' if value == 'empty' else label.encode())
            return path
        async def download_cover(self, _message, path):
            return await self.result('cover', cover_result, path)
        async def download_thumbnail(self, _message, path):
            return await self.result('thumb', thumb_result, path)
        async def generate_thumbnail(self, _video, path):
            return await self.result('generate', 'valid', path)
        async def upload_media(self, *args, **kwargs):
            path = kwargs['thumb_path']
            uploaded.append(Path(path).read_bytes() if path else None)
            return await super().upload_media(*args, **kwargs)
    item = message(1, kind=MediaKind.VIDEO, file_size=1)
    gateway = Gateway([item])
    config = make_config(count=1, mode='download_upload', options={
        'preserve_thumbnail': preserve, 'generate_thumbnail': generate})
    engine = TransferEngine(settings, repos, FakeProvider(gateway), FakeSink())
    runtime = engine.make_runtime(RunRecord('thumb-test', 1, config), config, scope='test', persist=False)
    runtime.temp_dir = settings.download_dir
    Path(runtime.temp_dir).mkdir(parents=True)
    assert await engine._deliver_download(runtime, gateway, [item], config.destinations[0], None)
    assert calls == expected
    assert uploaded == [expected[-1].encode() if expected else None]
    assert list(Path(runtime.temp_dir).iterdir()) == []

@pytest.mark.asyncio
async def test_album_upload_receives_each_videos_thumbnail(settings, repos):
    captured = []
    class Gateway(FakeGateway):
        async def download_cover(self, item, path):
            Path(path).write_bytes(str(item.message_id).encode())
            return path
        async def upload_media_group(self, *args, **kwargs):
            captured.extend(Path(path).read_bytes() for path in kwargs['thumb_paths'])
            return await super().upload_media_group(*args, **kwargs)
    items = [message(index, kind=MediaKind.VIDEO, file_size=1, media_group_id='album') for index in (1, 2)]
    gateway = Gateway(items)
    config = make_config(count=2, mode='download_upload', options={'preserve_thumbnail': True, 'generate_thumbnail': True})
    engine = TransferEngine(settings, repos, FakeProvider(gateway), FakeSink())
    runtime = engine.make_runtime(RunRecord('album-thumb', 1, config), config, scope='test', persist=False)
    runtime.temp_dir = settings.download_dir
    Path(runtime.temp_dir).mkdir(parents=True)
    assert await engine._deliver_download(runtime, gateway, items, config.destinations[0], None)
    assert captured == [b'1', b'2']
    assert list(Path(runtime.temp_dir).iterdir()) == []


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['preserve', 'best_frame'])
async def test_missing_source_thumbnail_uses_random_best_frame(settings, repos, mode):
    calls = []

    class Gateway(FakeGateway):
        async def generate_best_thumbnail(self, video_path, path, duration):
            calls.append((video_path, duration))
            Path(path).write_bytes(b'best-frame')
            return path

    item = message(1, kind=MediaKind.VIDEO, file_size=1)
    item.raw = SimpleNamespace(video=SimpleNamespace(duration=12))
    gateway = Gateway([item])
    config = make_config(count=1, mode='download_upload', options={
        'thumbnail_mode': mode,
    })
    engine = TransferEngine(settings, repos, FakeProvider(gateway), FakeSink())
    runtime = engine.make_runtime(
        RunRecord('best-thumb', 1, config), config, scope='test', persist=False
    )
    runtime.temp_dir = settings.download_dir
    Path(runtime.temp_dir).mkdir(parents=True)
    video_path = engine._download_path(runtime, item)
    Path(video_path).write_bytes(b'video')
    assert await engine._prepare_thumbnail(runtime, gateway, item)
    assert calls == [(video_path, 12.0)]
    for path in Path(runtime.temp_dir).iterdir():
        path.unlink()


@pytest.mark.asyncio
async def test_animation_does_not_generate_fallback_thumbnail(settings, repos):
    item = message(1, kind=MediaKind.ANIMATION, file_size=1)
    item.raw = SimpleNamespace(animation=SimpleNamespace(duration=5))
    gateway = FakeGateway([item])
    config = make_config(count=1, mode='download_upload', options={'thumbnail_mode': 'preserve'})
    engine = TransferEngine(settings, repos, FakeProvider(gateway), FakeSink())
    runtime = engine.make_runtime(
        RunRecord('anim-thumb', 1, config), config, scope='test', persist=False
    )
    runtime.temp_dir = settings.download_dir
    Path(runtime.temp_dir).mkdir(parents=True, exist_ok=True)
    # Must return None for animation so no static thumbnail image overrides the GIF
    assert await engine._prepare_thumbnail(runtime, gateway, item) is None


@pytest.mark.asyncio
async def test_pyrogram_gateway_upload_media_preserves_gif(settings, tmp_path):
    from unittest.mock import AsyncMock, MagicMock
    from tgtransfer.telegram.pyrogram_gateway import PyrogramGateway
    from tgtransfer.transfer.captions import CaptionResult

    mock_client = MagicMock()
    mock_client.send_animation = AsyncMock(return_value=SimpleNamespace(id=999))
    mock_client.send_photo = AsyncMock()
    mock_client.send_document = AsyncMock()

    gw = PyrogramGateway(mock_client, "test_acct", settings)
    gif_file = tmp_path / "funny.gif"
    gif_file.write_bytes(b"GIF89a" + b"\x00" * 20)

    # 1. Message with MediaKind.ANIMATION
    item1 = message(1, kind=MediaKind.ANIMATION, file_size=26)
    item1.raw = SimpleNamespace(animation=SimpleNamespace(duration=3, width=200, height=200))
    caption = CaptionResult(text="Cool gif", parse_mode=None, entities=None)
    result = await gw.upload_media(-1001, str(gif_file), item1, caption, thumb_path="static_thumb.jpg")
    assert result == 999
    assert mock_client.send_animation.called
    assert not mock_client.send_photo.called
    assert not mock_client.send_document.called
    call_kwargs = mock_client.send_animation.call_args[1]
    # thumb must NOT be passed to send_animation
    assert "thumb" not in call_kwargs or call_kwargs["thumb"] is None
    # file_name must end with .mp4 or .gif
    assert call_kwargs["file_name"].endswith((".gif", ".mp4"))

    mock_client.send_animation.reset_mock()

    # 2. Document with .gif filename must also upload via send_animation
    doc_item = message(2, kind=MediaKind.DOCUMENT, file_size=26)
    doc_item.file_name = "meme.gif"
    doc_item.raw = SimpleNamespace(document=SimpleNamespace(mime_type="image/gif", file_name="meme.gif"))
    result2 = await gw.upload_media(-1001, str(gif_file), doc_item, caption, thumb_path="thumb.jpg")
    assert result2 == 999
    assert mock_client.send_animation.called
    assert not mock_client.send_document.called

