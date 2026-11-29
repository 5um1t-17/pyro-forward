from __future__ import annotations

import pytest

from tgtransfer.transfer.captions import build_caption, sanitize_custom_caption
from tgtransfer.transfer.filters import filter_units, group_units, matches
from tgtransfer.transfer.models import CaptionOptions, FilterType, MediaKind, TransferMode, TransferOptions
from tests.conftest import make_config, message


def test_text_filter_is_strict():
    text = message(1, text="hello")
    photo = message(2, kind=MediaKind.PHOTO, caption="photo caption")
    poll_like = message(3, text="poll", kind=MediaKind.OTHER)
    service = message(4, text="joined", is_service=True)
    assert matches(text, FilterType.TEXT)
    assert not matches(photo, FilterType.TEXT)
    assert not matches(poll_like, FilterType.TEXT)
    assert not matches(service, FilterType.EVERYTHING)


def test_video_filter_includes_animations():
    video = message(1, kind=MediaKind.VIDEO)
    animation = message(2, kind=MediaKind.ANIMATION)
    photo = message(3, kind=MediaKind.PHOTO)
    assert matches(video, FilterType.VIDEOS)
    assert matches(animation, FilterType.VIDEOS)
    assert not matches(photo, FilterType.VIDEOS)


def test_media_filter_and_service_skip():
    document = message(1, kind=MediaKind.DOCUMENT)
    service = message(2, kind=MediaKind.PHOTO, is_service=True)
    assert matches(document, FilterType.MEDIA)
    assert not matches(service, FilterType.MEDIA)


def test_album_grouping_and_filtering_keeps_media_captions():
    first = message(1, kind=MediaKind.PHOTO, media_group_id="g1", caption="one")
    second = message(2, kind=MediaKind.VIDEO, media_group_id="g1", caption="two")
    third = message(3, text="plain")
    units = group_units([first, second, third])
    assert [len(unit) for unit in units] == [2, 1]
    kept, filtered = filter_units(units, FilterType.PHOTOS)
    assert len(kept) == 1 and kept[0][0].caption == "one"
    assert filtered == 2


def test_caption_preserve_custom_and_remove():
    item = message(1, kind=MediaKind.PHOTO, caption="source")
    preserve = build_caption(item, CaptionOptions(preserve_source=True))
    assert preserve.text == "source"
    assert preserve.parse_mode is None
    assert preserve.entities is None
    both = build_caption(item, CaptionOptions(preserve_source=True, custom_caption="<b>custom</b>"))
    assert both.text == "source\n\n<b>custom</b>"
    only_custom = build_caption(item, CaptionOptions(preserve_source=False, custom_caption="<b>custom</b>"))
    assert only_custom.text == "<b>custom</b>"
    removed = build_caption(item, CaptionOptions(preserve_source=False))
    assert removed.text is None
    text_item = message(2, text="plain")
    assert build_caption(text_item, CaptionOptions()).text == "plain"
    assert build_caption(text_item, CaptionOptions(preserve_source=False)).text is None


def test_html_sanitizer_rejects_scripts_and_bad_links():
    cleaned = sanitize_custom_caption('<script>alert(1)</script><b>ok</b> <a href="javascript:x">bad</a>')
    assert cleaned is not None
    assert "<script" not in cleaned
    assert "javascript:" not in cleaned
    assert "<b>ok</b>" in cleaned


def test_options_reject_incompatible_combinations():
    with pytest.raises(ValueError):
        TransferOptions(hide_forward_header=True).validate(TransferMode.COPY)
    with pytest.raises(ValueError):
        TransferOptions(preserve_thumbnail=True).validate(TransferMode.COPY)
    with pytest.raises(ValueError):
        TransferOptions(caption=CaptionOptions(custom_caption="x")).validate(TransferMode.FORWARD)


def test_config_requires_range_or_count():
    with pytest.raises(ValueError):
        make_config(count=None, start_id=None, end_id=None).validate()
    make_config(count=10).validate()
    make_config(count=None, start_id=1, end_id=10).validate()

@pytest.mark.parametrize('text, offset, length, expected', [
    ('😀Hello', 2, 5, '😀<b>Hello</b>'),
    ('A😀B', 1, 2, 'A<b>😀</b>B'),
    ('😀Hi🚀!', 2, 4, '😀<b>Hi🚀</b>!'),
    ('A😀B', 2, 1, 'A😀B'),
])
def test_caption_entities_use_utf16_offsets(text, offset, length, expected):
    from types import SimpleNamespace
    from tgtransfer.transfer.captions import entities_to_html
    entity = SimpleNamespace(type='bold', offset=offset, length=length)
    assert entities_to_html(text, [entity]) == expected


def test_combined_caption_keeps_formatting_after_emoji():
    from types import SimpleNamespace
    item = message(1, kind=MediaKind.PHOTO, caption='😀Hello')
    item.caption_entities = [SimpleNamespace(type='bold', offset=2, length=5)]
    result = build_caption(item, CaptionOptions(preserve_source=True, custom_caption='<i>custom</i>'))
    assert result.text == '😀<b>Hello</b>\n\n<i>custom</i>'


def test_preserved_caption_uses_html_for_every_supported_source_entity():
    """A source caption must use the same representation in every send path."""
    from types import SimpleNamespace

    text = "bold italic underline quote mono link mention emoji spoiler"
    spans = [
        ("bold", "bold"),
        ("italic", "italic"),
        ("underline", "underline"),
        ("blockquote", "quote"),
        ("code", "mono"),
        ("text_link", "link"),
        ("text_mention", "mention"),
        ("custom_emoji", "emoji"),
        ("spoiler", "spoiler"),
    ]
    entities = []
    for entity_type, value in spans:
        offset = text.index(value)
        values = {"type": entity_type, "offset": offset, "length": len(value)}
        if entity_type == "text_link":
            values["url"] = "https://example.com/target"
        elif entity_type == "text_mention":
            values["user"] = SimpleNamespace(id=123456)
        elif entity_type == "custom_emoji":
            values["custom_emoji_id"] = 987654321
        entities.append(SimpleNamespace(**values))
    item = message(1, kind=MediaKind.PHOTO, caption=text)
    item.caption_entities = entities

    result = build_caption(item, CaptionOptions(preserve_source=True))

    assert result.parse_mode == "html"
    assert result.entities is None
    assert result.text == (
        "<b>bold</b> <i>italic</i> <u>underline</u> <blockquote>quote</blockquote> "
        "<code>mono</code> <a href=\"https://example.com/target\">link</a> "
        "<a href=\"tg://user?id=123456\">mention</a> <emoji id=\"987654321\">emoji</emoji> "
        "<spoiler>spoiler</spoiler>"
    )


def test_spoiler_caption_markup_uses_pyrofork_html_dialect():
    assert sanitize_custom_caption("<tg-spoiler>hidden</tg-spoiler>") == "<spoiler>hidden</spoiler>"


def test_real_pyrofork_caption_entities_are_not_dropped():
    """Telegram app formatting uses enum values whose .value is a raw class."""
    from pyrogram.enums import MessageEntityType
    from pyrogram.types import MessageEntity
    from tgtransfer.transfer.captions import entities_to_html

    cases = [
        (MessageEntityType.BOLD, "bold", "<b>bold</b>"),
        (MessageEntityType.ITALIC, "italic", "<i>italic</i>"),
        (MessageEntityType.UNDERLINE, "under", "<u>under</u>"),
        (MessageEntityType.BLOCKQUOTE, "quote", "<blockquote>quote</blockquote>"),
        (MessageEntityType.CODE, "mono", "<code>mono</code>"),
    ]
    for entity_type, text, expected in cases:
        entity = MessageEntity(type=entity_type, offset=0, length=len(text))
        assert entities_to_html(text, [entity]) == expected


def test_classify_media_detects_gifs_and_animations():
    from pyrogram.types import Message, Animation, Document, Video
    from tgtransfer.telegram.pyrogram_gateway import classify_media

    # Native animation
    m_anim = Message(id=1)
    m_anim.animation = Animation(file_id="a1", file_unique_id="u1", width=100, height=100, duration=2)
    assert classify_media(m_anim) is MediaKind.ANIMATION

    # Document with .gif filename
    m_doc_gif = Message(id=2)
    m_doc_gif.document = Document(file_id="d1", file_unique_id="u2", file_name="funny_cat.gif")
    assert classify_media(m_doc_gif) is MediaKind.ANIMATION

    # Document with image/gif mime_type
    m_doc_mime = Message(id=3)
    m_doc_mime.document = Document(file_id="d2", file_unique_id="u3", mime_type="image/gif")
    assert classify_media(m_doc_mime) is MediaKind.ANIMATION

    # Video with .gif filename
    m_vid_gif = Message(id=4)
    m_vid_gif.video = Video(file_id="v1", file_unique_id="u4", width=100, height=100, duration=2, file_name="loop.gif")
    assert classify_media(m_vid_gif) is MediaKind.ANIMATION


def test_animation_download_path_preserves_animation_extension():
    from types import SimpleNamespace
    from tgtransfer.transfer.engine import TransferEngine

    runtime = SimpleNamespace(temp_dir="/tmp/test")
    engine = TransferEngine(None, None, None, None)

    # Animation with no filename defaults to .mp4
    ref1 = message(1, kind=MediaKind.ANIMATION)
    assert engine._download_path(runtime, ref1).endswith("1.mp4")

    # Animation with .gif filename uses .gif
    ref2 = message(2, kind=MediaKind.ANIMATION)
    ref2.file_name = "cute.gif"
    assert engine._download_path(runtime, ref2).endswith(".gif")

    # Animation with misleading image filename (.jpg) is NOT converted to .jpg
    ref3 = message(3, kind=MediaKind.ANIMATION)
    ref3.file_name = "preview.jpg"
    assert engine._download_path(runtime, ref3).endswith(".mp4")

