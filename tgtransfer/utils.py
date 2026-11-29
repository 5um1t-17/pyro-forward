from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, AsyncIterator, Iterable, Sequence, TypeVar

T = TypeVar("T")

HTML_ESCAPES = {"&": "&amp;", "<": "&lt;", ">": "&gt;"}

_TME_RE = re.compile(
    r"^(?:https?://)?(?:www\.)?(?:t|telegram)\.me/(?P<path>[^?#\s]+)"
    r"(?:\?[^#\s]*)?$",
    re.IGNORECASE,
)
_TME_C_RE = re.compile(r"^c/(?P<internal>\d+)(?:/\d+)?(?:/(?P<msg>\d+))?/?$", re.IGNORECASE)


@dataclass(frozen=True)
class ChatRef:
    kind: str
    value: str | int
    message_id: int | None = None
    username: str | None = None

    @property
    def display(self) -> str:
        return str(self.value)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def html_escape(value: str) -> str:
    return value.translate(str.maketrans(HTML_ESCAPES))


def parse_chat_ref(raw: str) -> ChatRef:
    text = (raw or "").strip()
    if not text:
        raise ValueError("Empty chat reference")
    match = _TME_RE.match(text)
    if match:
        path = match.group("path").strip("/")
        c_match = _TME_C_RE.match(path)
        if c_match:
            internal = int(c_match.group("internal"))
            parts = path.split("/")
            msg = parts[-1] if len(parts) >= 3 else None
            return ChatRef(
                kind="chat_id",
                value=-(10**12) - internal,
                message_id=int(msg) if msg else None,
            )
        parts = path.split("/")
        if parts[0] == "s" and len(parts) >= 3:
            parts = parts[1:]
        username = parts[0]
        msg = parts[-1] if len(parts) > 1 and parts[-1].isdigit() else None
        if username.startswith("+"):
            return ChatRef(kind="invite", value=text, message_id=int(msg) if msg else None)
        return ChatRef(
            kind="username",
            value=username.lstrip("@"),
            username=username.lstrip("@"),
            message_id=int(msg) if msg else None,
        )
    if text.startswith("@"):
        return ChatRef(kind="username", value=text[1:], username=text[1:])
    if re.fullmatch(r"-?\d+", text):
        return ChatRef(kind="chat_id", value=int(text))
    if text.startswith("+") or "joinchat" in text:
        return ChatRef(kind="invite", value=text)
    return ChatRef(kind="username", value=text.lstrip("@"), username=text.lstrip("@"))


def chat_internal_id(chat_id: int) -> int:
    value = abs(int(chat_id))
    if value > 10**12:
        return value - 10**12
    return value


def message_link(chat_id: int, message_id: int, username: str | None = None) -> str:
    if username:
        return f"https://t.me/{username.lstrip('@')}/{message_id}"
    if chat_id < 0:
        return f"https://t.me/c/{chat_internal_id(chat_id)}/{message_id}"
    return f"tg://user?id={chat_id}"


def format_bytes(value: int | float) -> str:
    size = float(value or 0)
    units = ["B", "KB", "MB", "GB", "TB"]
    for unit in units:
        if size < 1024 or unit == units[-1]:
            if unit == "B":
                return f"{int(size)} {unit}"
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TB"


def format_duration(seconds: float) -> str:
    total = max(0, int(seconds))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    if hours:
        return f"{hours}h {minutes:02d}m {secs:02d}s"
    if minutes:
        return f"{minutes}m {secs:02d}s"
    return f"{secs}s"


def format_dt(value: datetime | None) -> str:
    if not value:
        return "n/a"
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def chunked(items: Sequence[T], size: int) -> Iterable[Sequence[T]]:
    for index in range(0, len(items), max(1, size)):
        yield items[index : index + max(1, size)]


def batched(items: Iterable[T], size: int) -> Iterable[list[T]]:
    batch: list[T] = []
    for item in items:
        batch.append(item)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


def clamp(value: int, minimum: int, maximum: int) -> int:
    return max(minimum, min(maximum, value))


def parse_int(value: str, name: str, minimum: int | None = None, maximum: int | None = None) -> int:
    try:
        number = int((value or "").strip().replace("_", ""))
    except ValueError as exc:
        raise ValueError(f"{name} must be a number") from exc
    if minimum is not None and number < minimum:
        raise ValueError(f"{name} must be at least {minimum}")
    if maximum is not None and number > maximum:
        raise ValueError(f"{name} must be at most {maximum}")
    return number


def parse_range(text: str) -> tuple[int, int]:
    parts = re.split(r"\s*[-:]\s*", (text or "").strip(), maxsplit=1)
    if len(parts) != 2:
        raise ValueError("Range must look like 100-200")
    start = parse_int(parts[0], "Start")
    end = parse_int(parts[1], "End")
    if start > end:
        start, end = end, start
    return start, end


def truncate(value: str, limit: int = 64) -> str:
    value = (value or "").strip()
    return value if len(value) <= limit else value[: limit - 1] + "…"


def safe_progress_percent(current: int, total: int) -> float:
    if total <= 0:
        return 0.0
    return min(100.0, max(0.0, current * 100.0 / total))


def progress_bar(current: int, total: int, width: int = 16) -> str:
    ratio = safe_progress_percent(current, total) / 100.0
    filled = int(round(ratio * width))
    return "█" * filled + "░" * (width - filled)


async def aiter_windows(
    items: Sequence[T], size: int
) -> AsyncIterator[Sequence[T]]:
    for window in chunked(items, size):
        yield window
