from __future__ import annotations

from dataclasses import dataclass
from html import escape
from html.parser import HTMLParser
from typing import Any

from tgtransfer.transfer.models import CaptionOptions, MessageRef
from tgtransfer.utils import html_escape

ALLOWED_TAGS = {
    "b", "strong", "i", "em", "u", "ins", "s", "strike", "del",
    "code", "pre", "a", "br", "blockquote", "spoiler", "tg-spoiler", "span",
}
VOID_TAGS = {"br"}
MAX_CAPTION_LENGTH = 1024
ALLOWED_LINK_PREFIXES = ("http://", "https://", "tg://", "mailto:")
QUICK_CAPTION_MODES = {
    "keep": "Keep original caption",
    "append": "Original + saved custom caption",
    "replace": "Saved custom caption only",
    "remove": "Remove captions",
}


@dataclass
class CaptionResult:
    text: str | None = None
    parse_mode: str | None = None
    entities: Any = None


class _CaptionSanitizer(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=False)
        self.parts: list[str] = []
        self.stack: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = tag.lower()
        # Pyrofork's HTML parser uses <spoiler>, while Telegram's public HTML
        # documentation also commonly shows <tg-spoiler>.  Accept both for
        # saved captions, but always emit the form our sender can parse.
        if tag == "tg-spoiler":
            tag = "spoiler"
        if tag not in ALLOWED_TAGS:
            self.parts.append(escape(self.get_starttag_text() or ""))
            return
        if tag == "a":
            href = ""
            for name, value in attrs:
                if name.lower() == "href" and value:
                    href = value.strip()
                    break
            if not href.lower().startswith(ALLOWED_LINK_PREFIXES):
                self.parts.append("<a>")
                self.stack.append("a")
                return
            self.parts.append(f'<a href="{escape(href, quote=True)}">')
            self.stack.append("a")
            return
        if tag in VOID_TAGS:
            self.parts.append(f"<{tag}>")
            return
        self.parts.append(f"<{tag}>")
        self.stack.append(tag)

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() in VOID_TAGS:
            self.parts.append(f"<{tag.lower()}>")
        else:
            self.handle_starttag(tag, attrs)

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()
        if tag == "tg-spoiler":
            tag = "spoiler"
        if tag in self.stack:
            while self.stack:
                opened = self.stack.pop()
                self.parts.append(f"</{opened}>")
                if opened == tag:
                    break
        else:
            self.parts.append(escape(f"</{tag}>"))

    def handle_data(self, data: str) -> None:
        self.parts.append(escape(data, quote=False))

    def handle_entityref(self, name: str) -> None:
        self.parts.append(f"&{name};")

    def handle_charref(self, name: str) -> None:
        self.parts.append(f"&#{name};")

    def result(self) -> str:
        while self.stack:
            self.parts.append(f"</{self.stack.pop()}>")
        return "".join(self.parts)


def sanitize_custom_caption(value: str | None) -> str | None:
    if value is None:
        return None
    if not value.strip():
        return None
    parser = _CaptionSanitizer()
    try:
        parser.feed(value)
        parser.close()
    except Exception:
        return html_escape(value)
    return parser.result()


def telegram_text_length(value: str | None, parse_mode: str | None = None) -> int:
    """Count Telegram text after HTML formatting, in UTF-16 code units."""
    text = value or ""
    if parse_mode == "html":
        class TextParser(HTMLParser):
            def __init__(self):
                super().__init__(convert_charrefs=True)
                self.parts = []
            def handle_data(self, data):
                self.parts.append(data)
            def handle_starttag(self, tag, attrs):
                if tag.lower() == "br":
                    self.parts.append("\n")
        parser = TextParser()
        parser.feed(text)
        parser.close()
        text = "".join(parser.parts)
    return len(text.encode("utf-16-le")) // 2


def valid_caption_length(value: str | None) -> bool:
    return telegram_text_length(value, "html") <= MAX_CAPTION_LENGTH


def quick_caption_flags(settings: dict[str, Any]) -> tuple[bool, bool]:
    """Expose independent switches while retaining existing saved caption modes."""
    mode = settings.get("quick_caption_mode", "keep")
    if mode not in QUICK_CAPTION_MODES:
        mode = "keep"
    return mode in {"keep", "append"}, mode in {"append", "replace"}


def quick_caption_options(settings: dict[str, Any]) -> CaptionOptions:
    """Freeze the user's quick-command caption choices into each new run."""
    mode = settings.get("quick_caption_mode", "keep")
    if mode not in QUICK_CAPTION_MODES:
        mode = "keep"
    custom = None
    if mode in {"append", "replace"}:
        custom = sanitize_custom_caption(settings.get("custom_caption"))
        if not custom:
            raise ValueError("Set a custom caption in /settings first, or choose Keep original caption for /batch and /dw.")
        if not valid_caption_length(custom):
            raise ValueError("Your saved custom caption is too long. Shorten it in /settings to 1024 characters or fewer.")
    return CaptionOptions(preserve_source=mode in {"keep", "append"}, custom_caption=custom)


def build_caption(message: MessageRef, options: CaptionOptions) -> CaptionResult:
    text_message = not message.has_media and bool(message.text)
    source = (
        (message.text if text_message else message.caption)
        if options.preserve_source
        else None
    )
    source_entities = message.text_entities if text_message else message.caption_entities
    custom = sanitize_custom_caption(options.custom_caption) if options.has_custom else None
    if not source and not custom:
        return CaptionResult()
    if custom and not source:
        return CaptionResult(text=custom, parse_mode="html")
    if source and not custom:
        # Do not hand the source MessageEntity objects back to the client.
        # This works for a direct upload, but gets lost by media-group and
        # caption-edit paths and has varied between Pyrogram/Pyrofork versions.
        # Rendering the source entities to Pyrofork's HTML dialect gives every
        # delivery path the same complete, immutable caption representation.
        return CaptionResult(
            text=entities_to_html(source, source_entities) if source_entities else source,
            parse_mode="html" if source_entities else None,
        )
    assert source is not None and custom is not None
    rendered_source = entities_to_html(source, source_entities)
    return CaptionResult(text=f"{rendered_source}\n\n{custom}", parse_mode="html")


ENTITY_TAGS = {
    "bold": ("<b>", "</b>"),
    "italic": ("<i>", "</i>"),
    "underline": ("<u>", "</u>"),
    "strikethrough": ("<s>", "</s>"),
    "strike": ("<s>", "</s>"),
    "spoiler": ("<spoiler>", "</spoiler>"),
    "code": ("<code>", "</code>"),
    "pre": ("<pre>", "</pre>"),
    "blockquote": ("<blockquote>", "</blockquote>"),
    "expandable_blockquote": ("<blockquote expandable>", "</blockquote>"),
}


def _entity_name(entity: Any) -> str:
    import re

    entity_type = getattr(entity, "type", None)
    value = getattr(entity_type, "value", None)
    if isinstance(value, str):
        return value.lower()
    # Pyrofork's MessageEntityType enum stores the raw Telegram entity *class*
    # in .value (for example MessageEntityType.BOLD.value is
    # MessageEntityBold).  Treating the enum instance itself as the type turns
    # every real Telegram entity into "message_entity_type", which silently
    # drops all formatting during a download/reupload.
    if isinstance(value, type):
        raw = value.__name__
    elif isinstance(entity_type, str):
        raw = entity_type
    elif isinstance(entity_type, type):
        raw = entity_type.__name__
    elif entity_type is not None:
        raw = entity_type.__class__.__name__
    else:
        raw = entity.__class__.__name__
    raw = raw.split(".")[-1]
    raw = raw.replace("MessageEntity", "")
    name = re.sub(r"(?<!^)(?=[A-Z])", "_", raw).lower()
    if name == "text_url":
        return "text_link"
    if name == "strike":
        return "strikethrough"
    return name


def entities_to_html(text: str, entities: Any) -> str:
    if not entities:
        return escape(text, quote=False)
    # Coerce to a plain Python str in case a Pyrogram Message object (or
    # similar type with a custom __getitem__ that mishandles surrogate pairs)
    # is passed instead, which would otherwise raise UnicodeDecodeError on
    # text[index] below.
    if not isinstance(text, str):
        text = getattr(text, "text", str(text)) if text is not None else ""
    # Telegram entity offsets count UTF-16 code units, while Python indexes
    # Unicode characters. Only map complete character boundaries.
    boundaries = {0: 0}
    utf16_length = 0
    for index, character in enumerate(text, start=1):
        utf16_length += 2 if ord(character) > 0xFFFF else 1
        boundaries[utf16_length] = index
    spans: list[tuple[int, int, str, str]] = []
    for entity in entities:
        name = _entity_name(entity)
        offset = int(getattr(entity, "offset", 0))
        length = int(getattr(entity, "length", 0))
        if length <= 0:
            continue
        start = boundaries.get(max(0, offset))
        end = boundaries.get(min(utf16_length, offset + length))
        if start is None or end is None or start >= end:
            continue
        if name == "text_link":
            url = getattr(entity, "url", "") or ""
            if not str(url).lower().startswith(ALLOWED_LINK_PREFIXES):
                continue
            spans.append((start, end, f'<a href="{escape(str(url), quote=True)}">', "</a>"))
        elif name == "text_mention":
            user = getattr(entity, "user", None)
            user_id = getattr(user, "id", None) or getattr(entity, "user_id", None)
            if user_id is None:
                continue
            spans.append((start, end, f'<a href="tg://user?id={int(user_id)}">', "</a>"))
        elif name == "custom_emoji":
            emoji_id = getattr(entity, "custom_emoji_id", None)
            if emoji_id is None:
                continue
            spans.append((start, end, f'<emoji id="{int(emoji_id)}">', "</emoji>"))
        elif name == "pre":
            language = getattr(entity, "language", "") or ""
            attribute = f' language="{escape(str(language), quote=True)}"' if language else ""
            spans.append((start, end, f"<pre{attribute}>", "</pre>"))
        elif name in {"url", "email", "phone_number", "mention", "hashtag", "cashtag", "bot_command"}:
            continue
        elif name in ENTITY_TAGS:
            open_tag, close_tag = ENTITY_TAGS[name]
            spans.append((start, end, open_tag, close_tag))
    if not spans:
        return escape(text, quote=False)
    spans.sort(key=lambda item: (item[0], -(item[1] - item[0])))
    output: list[str] = []
    active: list[tuple[int, int, str, str]] = []
    for index in range(len(text) + 1):
        desired = [
            span for span in spans if span[0] <= index < span[1] and index < len(text)
        ]
        desired.sort(key=lambda item: (item[0], -(item[1] - item[0]), item[2]))
        common = 0
        while (
            common < len(active)
            and common < len(desired)
            and active[common][:2] == desired[common][:2]
            and active[common][2:] == desired[common][2:]
        ):
            common += 1
        while len(active) > common:
            output.append(active.pop()[3])
        while len(active) < len(desired):
            span = desired[len(active)]
            output.append(span[2])
            active.append(span)
        if index < len(text):
            try:
                output.append(escape(text[index], quote=False))
            except (UnicodeDecodeError, UnicodeEncodeError):
                # text[index] can hit Pyrogram's Message.__getitem__ if a
                # Message object was passed instead of a plain str; skip the
                # character rather than crashing the whole transfer.
                output.append("")
    while active:
        output.append(active.pop()[3])
    return "".join(output)
