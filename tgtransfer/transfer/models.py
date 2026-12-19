from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
import math
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from tgtransfer.utils import format_bytes, format_duration, format_dt, html_escape, utcnow


class TransferMode(str, Enum):
    FORWARD = "forward"
    COPY = "copy"
    DOWNLOAD_UPLOAD = "download_upload"

    @property
    def label(self) -> str:
        return {
            TransferMode.FORWARD: "Forward",
            TransferMode.COPY: "Copy",
            TransferMode.DOWNLOAD_UPLOAD: "Download Mode",
        }[self]


class FilterType(str, Enum):
    EVERYTHING = "everything"
    PHOTOS = "photos"
    VIDEOS = "videos"
    DOCUMENTS = "documents"
    TEXT = "text"
    MEDIA = "media"

    @property
    def label(self) -> str:
        return self.value.capitalize()


class MediaKind(str, Enum):
    NONE = "none"
    PHOTO = "photo"
    VIDEO = "video"
    ANIMATION = "animation"
    DOCUMENT = "document"
    AUDIO = "audio"
    VOICE = "voice"
    VIDEO_NOTE = "video_note"
    STICKER = "sticker"
    OTHER = "other"


class RunStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    PAUSED = "paused"
    SKIPPING = "skipping"
    STOPPING = "stopping"
    COMPLETED = "completed"
    FAILED = "failed"
    INTERRUPTED = "interrupted"
    CANCELLED = "cancelled"

    @property
    def terminal(self) -> bool:
        return self in {
            RunStatus.COMPLETED,
            RunStatus.FAILED,
            RunStatus.INTERRUPTED,
            RunStatus.CANCELLED,
        }


@dataclass(frozen=True)
class ChatInfo:
    chat_id: int
    title: str
    username: str | None = None
    chat_type: str = "channel"
    is_owner: bool = False
    is_admin: bool = False
    can_send: bool = True

    @property
    def sendable(self) -> bool:
        return self.can_send and not self.chat_type == "private_bot"

    @property
    def link(self) -> str:
        if self.username:
            return f"https://t.me/{self.username}"
        if self.chat_id < 0:
            from tgtransfer.utils import chat_internal_id

            return f"https://t.me/c/{chat_internal_id(self.chat_id)}"
        return ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "chat_id": self.chat_id,
            "title": self.title,
            "username": self.username,
            "chat_type": self.chat_type,
            "is_owner": self.is_owner,
            "is_admin": self.is_admin,
            "can_send": self.can_send,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ChatInfo":
        return cls(
            chat_id=int(data["chat_id"]),
            title=str(data.get("title") or data["chat_id"]),
            username=data.get("username"),
            chat_type=data.get("chat_type", "channel"),
            is_owner=bool(data.get("is_owner", False)),
            is_admin=bool(data.get("is_admin", False)),
            can_send=bool(data.get("can_send", True)),
        )


@dataclass(frozen=True)
class Destination:
    chat_id: int
    title: str
    username: str | None = None

    @property
    def label(self) -> str:
        return self.title or str(self.chat_id)

    def to_dict(self) -> dict[str, Any]:
        return {"chat_id": self.chat_id, "title": self.title, "username": self.username}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Destination":
        return cls(
            chat_id=int(data["chat_id"]),
            title=str(data.get("title") or data["chat_id"]),
            username=data.get("username"),
        )


@dataclass
class MessageRef:
    chat_id: int
    message_id: int
    kind: MediaKind = MediaKind.NONE
    text: str | None = None
    text_entities: Any = None
    caption: str | None = None
    caption_entities: Any = None
    date: datetime | None = None
    media_group_id: str | None = None
    reply_to_message_id: int | None = None
    has_protected_content: bool = False
    file_size: int = 0
    file_name: str | None = None
    link: str = ""
    is_service: bool = False
    has_media: bool = False
    raw: Any = None
    username: str | None = None
    has_thumbnail: bool = False

    @property
    def is_album(self) -> bool:
        return self.media_group_id is not None

    @property
    def can_have_caption(self) -> bool:
        return self.has_media or bool(self.caption)


@dataclass
class CaptionOptions:
    preserve_source: bool = True
    custom_caption: str | None = None

    @property
    def has_custom(self) -> bool:
        return bool(self.custom_caption)

    @property
    def removes_source(self) -> bool:
        return not self.preserve_source

    def to_dict(self) -> dict[str, Any]:
        return {
            "preserve_source": self.preserve_source,
            "custom_caption": self.custom_caption,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> "CaptionOptions":
        data = data or {}
        return cls(
            preserve_source=bool(data.get("preserve_source", True)),
            custom_caption=data.get("custom_caption") or None,
        )


THUMBNAIL_MODES = {"preserve", "first_frame", "best_frame", "none"}


def resolve_thumbnail_mode(
    mode: str | None,
    *,
    preserve_thumbnail: bool,
    generate_thumbnail: bool,
) -> str:
    if mode is not None:
        if mode not in THUMBNAIL_MODES:
            raise ValueError(f"Unknown thumbnail mode: {mode}")
        return mode
    if preserve_thumbnail:
        return "preserve"
    if generate_thumbnail:
        return "first_frame"
    return "none"


@dataclass
class TransferOptions:
    caption: CaptionOptions = field(default_factory=CaptionOptions)
    dedupe: bool = False
    hide_forward_header: bool = False
    preserve_thumbnail: bool = False
    generate_thumbnail: bool = False
    thumbnail_mode: str | None = None
    fallback_to_reupload: bool = True
    reply_mapping: bool = True
    parallel_transfer: bool = True

    @property
    def selected_thumbnail_mode(self) -> str:
        return resolve_thumbnail_mode(
            self.thumbnail_mode,
            preserve_thumbnail=self.preserve_thumbnail,
            generate_thumbnail=self.generate_thumbnail,
        )

    def select_thumbnail_mode(self, mode: str) -> None:
        self.thumbnail_mode = resolve_thumbnail_mode(
            mode,
            preserve_thumbnail=self.preserve_thumbnail,
            generate_thumbnail=self.generate_thumbnail,
        )
        self.preserve_thumbnail = self.thumbnail_mode == "preserve"
        self.generate_thumbnail = self.thumbnail_mode in {
            "preserve",
            "first_frame",
            "best_frame",
        }

    def to_dict(self) -> dict[str, Any]:
        thumbnail_mode = self.selected_thumbnail_mode
        return {
            "caption": self.caption.to_dict(),
            "dedupe": self.dedupe,
            "hide_forward_header": self.hide_forward_header,
            "preserve_thumbnail": thumbnail_mode == "preserve",
            "generate_thumbnail": thumbnail_mode in {"preserve", "first_frame", "best_frame"},
            "thumbnail_mode": thumbnail_mode,
            "fallback_to_reupload": self.fallback_to_reupload,
            "reply_mapping": self.reply_mapping,
            "parallel_transfer": self.parallel_transfer,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> "TransferOptions":
        data = data or {}
        preserve_thumbnail = bool(data.get("preserve_thumbnail", False))
        generate_thumbnail = bool(data.get("generate_thumbnail", False))
        thumbnail_mode = resolve_thumbnail_mode(
            data.get("thumbnail_mode"),
            preserve_thumbnail=preserve_thumbnail,
            generate_thumbnail=generate_thumbnail,
        )
        return cls(
            caption=CaptionOptions.from_dict(data.get("caption")),
            # Duplicate protection is retired globally; keep the field only for
            # backwards-compatible config serialization.
            dedupe=False,
            hide_forward_header=bool(data.get("hide_forward_header", False)),
            preserve_thumbnail=thumbnail_mode == "preserve",
            generate_thumbnail=thumbnail_mode in {"preserve", "first_frame", "best_frame"},
            thumbnail_mode=thumbnail_mode,
            fallback_to_reupload=bool(data.get("fallback_to_reupload", True)),
            reply_mapping=bool(data.get("reply_mapping", True)),
            parallel_transfer=bool(data.get("parallel_transfer", True)),
        )

    def validate(self, mode: TransferMode) -> None:
        if self.hide_forward_header and mode is not TransferMode.FORWARD:
            raise ValueError("Hide forward header is only available in Forward mode")
        if mode is TransferMode.FORWARD and self.caption.has_custom:
            raise ValueError(
                "Custom captions are not available in Forward mode; Telegram forwards the original caption"
            )
        if self.selected_thumbnail_mode != "none" and mode is not TransferMode.DOWNLOAD_UPLOAD:
            raise ValueError("Thumbnail options are only available in Download and Re-upload mode")

    def summary(self) -> str:
        parts: list[str] = []
        if self.caption.has_custom and self.caption.preserve_source:
            parts.append("source caption + custom caption")
        elif self.caption.has_custom:
            parts.append("custom caption only")
        elif self.caption.preserve_source:
            parts.append("preserve source caption")
        else:
            parts.append("remove caption")
        if self.hide_forward_header:
            parts.append("hide forward header")
        thumbnail_mode = self.selected_thumbnail_mode
        if thumbnail_mode == "preserve":
            parts.append("preserve source thumbnail with best-frame fallback")
        elif thumbnail_mode == "first_frame":
            parts.append("first-frame thumbnail")
        elif thumbnail_mode == "best_frame":
            parts.append("random best-frame thumbnail")
        if self.fallback_to_reupload:
            parts.append("fallback to re-upload")
        if self.reply_mapping:
            parts.append("reply mapping")
        if self.parallel_transfer:
            parts.append("parallel chunks")
        return ", ".join(parts)


@dataclass
class ScheduleSpec:
    kind: str
    timezone: str = "UTC"
    run_at: datetime | None = None
    weekday: int | None = None
    time_utc: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "timezone": self.timezone,
            "run_at": self.run_at.isoformat() if self.run_at else None,
            "weekday": self.weekday,
            "time_utc": self.time_utc,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> "ScheduleSpec | None":
        if not data:
            return None
        run_at = data.get("run_at")
        return cls(
            kind=data.get("kind", "once"),
            timezone=data.get("timezone", "UTC"),
            run_at=_parse_dt(run_at),
            weekday=data.get("weekday"),
            time_utc=data.get("time_utc"),
        )

    def next_run_after(self, now: datetime) -> datetime | None:
        if self.kind == "once":
            return self.run_at
        try:
            tz = ZoneInfo(self.timezone)
        except (ZoneInfoNotFoundError, ValueError):
            tz = timezone.utc
        hour, minute = _parse_hhmm(self.time_utc or "00:00")
        local_now = now.astimezone(tz)
        candidate = local_now.replace(hour=hour, minute=minute, second=0, microsecond=0)
        if self.kind == "daily":
            if candidate <= local_now:
                candidate = candidate.replace(day=candidate.day) + _one_day()
        elif self.kind == "weekly":
            target = int(self.weekday or 0)
            delta = (target - candidate.weekday()) % 7
            candidate = candidate + _days(delta)
            if candidate <= local_now:
                candidate = candidate + _days(7)
        else:
            return None
        return candidate.astimezone(timezone.utc)

    def display(self) -> str:
        if self.kind == "once":
            return f"once at {format_dt(self.run_at)}"
        if self.kind == "daily":
            return f"daily at {self.time_utc} ({self.timezone})"
        days = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
        day = days[int(self.weekday or 0) % 7]
        return f"weekly on {day} at {self.time_utc} ({self.timezone})"


def _parse_dt(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _parse_hhmm(value: str) -> tuple[int, int]:
    parts = value.strip().split(":")
    if len(parts) != 2:
        raise ValueError("Time must use HH:MM")
    hour, minute = int(parts[0]), int(parts[1])
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise ValueError("Time must use a valid HH:MM value")
    return hour, minute


def _one_day():
    from datetime import timedelta

    return timedelta(days=1)


def _days(value: int):
    from datetime import timedelta

    return timedelta(days=value)


@dataclass
class TransferConfig:
    account_id: str
    source: ChatInfo
    destinations: list[Destination]
    mode: TransferMode = TransferMode.DOWNLOAD_UPLOAD
    filter: FilterType = FilterType.EVERYTHING
    count: int | None = None
    start_id: int | None = None
    end_id: int | None = None
    options: TransferOptions = field(default_factory=TransferOptions)
    delay_seconds: float = 0.5
    schedule: ScheduleSpec | None = None
    title: str = ""
    selected_message_ids: list[int] | None = None
    prompt_large_files: bool = False

    def force_download_upload(self) -> "TransferConfig":
        """Normalize a user-facing transfer to the bot's single supported mode."""
        self.mode = TransferMode.DOWNLOAD_UPLOAD
        self.options.hide_forward_header = False
        return self

    def validate(self) -> None:
        if self.selected_message_ids is not None:
            if not self.selected_message_ids or len(self.selected_message_ids) > 10000 or any(
                type(mid) is not int or mid < 1 for mid in self.selected_message_ids
            ):
                raise ValueError("Select between 1 and 10000 positive message IDs")
        if not self.account_id:
            raise ValueError("A linked account is required")
        if not self.destinations:
            raise ValueError("Select at least one destination")
        if any(d.chat_id == self.source.chat_id for d in self.destinations):
            raise ValueError("Source and destination cannot be the same chat")
        if self.count is not None:
            if self.count < 1 or self.count > 10000:
                raise ValueError("Count must be between 1 and 10000")
        elif self.start_id is None or self.end_id is None:
            raise ValueError("Choose either latest N messages or a start/end range")
        elif self.start_id < 1 or self.end_id < self.start_id:
            raise ValueError("Invalid message range")
        if not math.isfinite(self.delay_seconds) or self.delay_seconds < 0 or self.delay_seconds > 3600:
            raise ValueError("Delay must be between 0 and 3600 seconds")
        self.options.validate(self.mode)

    @property
    def range_label(self) -> str:
        if self.selected_message_ids is not None:
            return f"{len(set(self.selected_message_ids))} selected messages"
        if self.count is not None:
            return f"latest {self.count} messages"
        return f"messages {self.start_id}-{self.end_id}"

    @property
    def label(self) -> str:
        if self.title:
            return self.title
        dest = self.destinations[0].label if self.destinations else "no destination"
        extra = f" +{len(self.destinations) - 1}" if len(self.destinations) > 1 else ""
        return f"{self.mode.label} {self.source.title} → {dest}{extra}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "account_id": self.account_id,
            "source": self.source.to_dict(),
            "destinations": [d.to_dict() for d in self.destinations],
            "mode": self.mode.value,
            "filter": self.filter.value,
            "count": self.count,
            "start_id": self.start_id,
            "end_id": self.end_id,
            "options": self.options.to_dict(),
            "delay_seconds": self.delay_seconds,
            "schedule": self.schedule.to_dict() if self.schedule else None,
            "title": self.title,
            "selected_message_ids": self.selected_message_ids,
            "prompt_large_files": self.prompt_large_files,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "TransferConfig":
        return cls(
            account_id=str(data["account_id"]),
            source=ChatInfo.from_dict(data["source"]),
            destinations=[Destination.from_dict(d) for d in data.get("destinations", [])],
            mode=TransferMode(data.get("mode", TransferMode.DOWNLOAD_UPLOAD.value)),
            filter=FilterType(data.get("filter", "everything")),
            count=data.get("count"),
            start_id=data.get("start_id"),
            end_id=data.get("end_id"),
            options=TransferOptions.from_dict(data.get("options")),
            delay_seconds=float(data.get("delay_seconds", 0.5)),
            schedule=ScheduleSpec.from_dict(data.get("schedule")),
            title=data.get("title", ""),
            selected_message_ids=data.get("selected_message_ids"),
            prompt_large_files=bool(data.get("prompt_large_files", False)),
        )


@dataclass
class SkippedItem:
    message_id: int
    link: str
    reason: str
    destination: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "message_id": self.message_id,
            "link": self.link,
            "reason": self.reason,
            "destination": self.destination,
        }


@dataclass
class TaskSnapshot:
    run_id: str
    user_id: int
    report_chat_id: int
    label: str
    status: RunStatus
    source_title: str
    source_chat_id: int
    destinations: list[str]
    mode: str
    active_mode: str
    filter_label: str
    range_label: str
    current_message_id: int | None
    current_link: str | None
    item_status: str
    fetching_window: str
    completed: int
    skipped: int
    failed: int
    filtered: int
    bytes_transferred: int
    started_at: datetime | None
    elapsed_seconds: float
    paused: bool
    download_current: int
    download_total: int
    upload_current: int
    upload_total: int
    skipped_items: list[SkippedItem]
    options_label: str
    next_position: str
    task_number: int = 1
    error: str | None = None
    finished_at: datetime | None = None
    total: int = 0
    stage_progress: float = 0.0
    delay_progress: float = 0.0
    delay_total: float = 0.0
    download_speed_bps: float = 0.0
    upload_speed_bps: float = 0.0
    download_elapsed_seconds: float = 0.0
    upload_elapsed_seconds: float = 0.0
    current_file_name: str = ""
    current_kind: str = ""
    range_start_id: int | None = None
    range_end_id: int | None = None
    workflow: str = "transfer"
    progress_message_id: int | None = None
    skipped_list_truncated: bool = False

    @property
    def progress_line(self) -> str:
        data = f"{format_bytes(self.bytes_transferred)}"
        return (
            f"{self.completed} done, {self.skipped} skipped, {self.failed} failed, "
            f"{self.filtered} filtered, {data}"
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "user_id": self.user_id,
            "report_chat_id": self.report_chat_id,
            "label": self.label,
            "status": self.status.value,
            "source_title": self.source_title,
            "source_chat_id": self.source_chat_id,
            "destinations": self.destinations,
            "mode": self.mode,
            "active_mode": self.active_mode,
            "filter_label": self.filter_label,
            "range_label": self.range_label,
            "current_message_id": self.current_message_id,
            "current_link": self.current_link,
            "item_status": self.item_status,
            "fetching_window": self.fetching_window,
            "completed": self.completed,
            "skipped": self.skipped,
            "failed": self.failed,
            "filtered": self.filtered,
            "bytes_transferred": self.bytes_transferred,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "elapsed_seconds": self.elapsed_seconds,
            "paused": self.paused,
            "download_current": self.download_current,
            "download_total": self.download_total,
            "upload_current": self.upload_current,
            "upload_total": self.upload_total,
            "skipped_items": [item.to_dict() for item in self.skipped_items],
            "options_label": self.options_label,
            "next_position": self.next_position,
            "task_number": self.task_number,
            "error": self.error,
            "finished_at": self.finished_at.isoformat() if self.finished_at else None,
            "total": self.total,
            "stage_progress": self.stage_progress,
            "delay_progress": self.delay_progress,
            "delay_total": self.delay_total,
            "download_speed_bps": self.download_speed_bps,
            "upload_speed_bps": self.upload_speed_bps,
            "download_elapsed_seconds": self.download_elapsed_seconds,
            "upload_elapsed_seconds": self.upload_elapsed_seconds,
            "current_file_name": self.current_file_name,
            "current_kind": self.current_kind,
            "range_start_id": self.range_start_id,
            "range_end_id": self.range_end_id,
            "workflow": self.workflow,
            "progress_message_id": self.progress_message_id,
            "skipped_list_truncated": self.skipped_list_truncated,
        }


@dataclass
class RunRecord:
    run_id: str
    user_id: int
    config: TransferConfig
    status: RunStatus = RunStatus.PENDING
    resolved_start_id: int | None = None
    resolved_end_id: int | None = None
    current_message_id: int | None = None
    last_committed_id: int | None = None
    counters: dict[str, int] = field(default_factory=dict)
    skipped_items: list[dict[str, Any]] = field(default_factory=list)
    skipped_list_truncated: bool = False
    current_window: tuple[int, int] | None = None
    report_chat_id: int = 0
    job_id: str | None = None
    error: str | None = None
    active_mode: str | None = None
    created_at: datetime = field(default_factory=utcnow)
    started_at: datetime | None = None
    updated_at: datetime = field(default_factory=utcnow)
    finished_at: datetime | None = None
    workflow: str = "transfer"
    progress_message_id: int | None = None

    def counters_with_defaults(self) -> dict[str, int]:
        base = {"completed": 0, "skipped": 0, "failed": 0, "filtered": 0, "bytes": 0}
        base.update(self.counters or {})
        return base

    def to_db(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "user_id": self.user_id,
            "config": self.config.to_dict(),
            "status": self.status.value,
            "resolved_start_id": self.resolved_start_id,
            "resolved_end_id": self.resolved_end_id,
            "current_message_id": self.current_message_id,
            "last_committed_id": self.last_committed_id,
            "counters": self.counters_with_defaults(),
            "skipped_items": self.skipped_items,
            "skipped_list_truncated": self.skipped_list_truncated,
            "current_window": list(self.current_window) if self.current_window else None,
            "report_chat_id": self.report_chat_id,
            "job_id": self.job_id,
            "error": self.error,
            "active_mode": self.active_mode,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "updated_at": self.updated_at,
            "finished_at": self.finished_at,
            "workflow": self.workflow,
            "progress_message_id": self.progress_message_id,
        }

    @classmethod
    def from_db(cls, data: dict[str, Any]) -> "RunRecord":
        window = data.get("current_window")
        return cls(
            run_id=data["run_id"],
            user_id=int(data["user_id"]),
            config=TransferConfig.from_dict(data["config"]),
            status=RunStatus(data.get("status", "pending")),
            resolved_start_id=data.get("resolved_start_id"),
            resolved_end_id=data.get("resolved_end_id"),
            current_message_id=data.get("current_message_id"),
            last_committed_id=data.get("last_committed_id"),
            counters=data.get("counters") or {},
            skipped_items=data.get("skipped_items") or [],
            skipped_list_truncated=bool(data.get("skipped_list_truncated", False)),
            current_window=(int(window[0]), int(window[1])) if window else None,
            report_chat_id=int(data.get("report_chat_id") or 0),
            job_id=data.get("job_id"),
            error=data.get("error"),
            active_mode=data.get("active_mode"),
            created_at=_parse_dt(data.get("created_at")) or utcnow(),
            started_at=_parse_dt(data.get("started_at")),
            updated_at=_parse_dt(data.get("updated_at")) or utcnow(),
            finished_at=_parse_dt(data.get("finished_at")),
            workflow=data.get("workflow", "transfer"),
            progress_message_id=data.get("progress_message_id"),
        )


def snapshot_from_run(
    run: RunRecord,
    *,
    task_number: int = 1,
    current_link: str | None = None,
    item_status: str = "",
    download: tuple[int, int] = (0, 0),
    upload: tuple[int, int] = (0, 0),
    paused: bool = False,
    active_mode: str | None = None,
    elapsed: float | None = None,
    stage_progress: float = 0.0,
    delay_progress: float = 0.0,
    delay_total: float = 0.0,
    download_speed_bps: float = 0.0,
    upload_speed_bps: float = 0.0,
    download_elapsed_seconds: float = 0.0,
    upload_elapsed_seconds: float = 0.0,
) -> TaskSnapshot:
    counters = run.counters_with_defaults()
    now = utcnow()
    start = run.started_at or run.created_at
    elapsed_seconds = elapsed if elapsed is not None else max(0.0, (now - start).total_seconds())
    if run.status.terminal and run.finished_at:
        elapsed_seconds = max(0.0, (run.finished_at - start).total_seconds())
    next_position = "n/a"
    if run.resolved_start_id is not None and run.resolved_end_id is not None:
        if run.last_committed_id is not None:
            next_position = f"after message {run.last_committed_id}"
        else:
            next_position = f"from message {run.resolved_start_id}"
    return TaskSnapshot(
        workflow=run.workflow,
        progress_message_id=run.progress_message_id,
        skipped_list_truncated=run.skipped_list_truncated,
        run_id=run.run_id,
        user_id=run.user_id,
        report_chat_id=run.report_chat_id,
        label=run.config.label,
        status=run.status,
        source_title=run.config.source.title,
        source_chat_id=run.config.source.chat_id,
        destinations=[d.label for d in run.config.destinations],
        mode=run.config.mode.label,
        active_mode=active_mode or run.config.mode.label,
        filter_label=run.config.filter.label,
        range_label=run.config.range_label,
        current_message_id=run.current_message_id,
        current_link=current_link,
        item_status=item_status,
        fetching_window=(
            f"{run.current_window[0]}-{run.current_window[1]}" if run.current_window else "n/a"
        ),
        completed=counters["completed"],
        skipped=counters["skipped"],
        failed=counters["failed"],
        filtered=counters["filtered"],
        bytes_transferred=counters["bytes"],
        started_at=run.started_at,
        elapsed_seconds=elapsed_seconds,
        paused=paused,
        download_current=download[0],
        download_total=download[1],
        upload_current=upload[0],
        upload_total=upload[1],
        skipped_items=[SkippedItem(**item) for item in run.skipped_items],
        options_label=run.config.options.summary(),
        next_position=next_position,
        task_number=task_number,
        error=run.error,
        finished_at=run.finished_at,
        total=(
            len(set(run.config.selected_message_ids)) if run.config.selected_message_ids is not None else
            max(0, run.resolved_end_id - run.resolved_start_id + 1)
            if run.resolved_start_id is not None and run.resolved_end_id is not None
            else int(run.config.count or 0)
        ),
        stage_progress=max(0.0, min(1.0, stage_progress)),
        delay_progress=max(0.0, min(1.0, delay_progress)),
        delay_total=max(0.0, delay_total),
        download_speed_bps=max(0.0, download_speed_bps),
        upload_speed_bps=max(0.0, upload_speed_bps),
        download_elapsed_seconds=max(0.0, download_elapsed_seconds),
        upload_elapsed_seconds=max(0.0, upload_elapsed_seconds),
        range_start_id=run.resolved_start_id,
        range_end_id=run.resolved_end_id,
    )


def final_report(snapshot: TaskSnapshot) -> str | list[str]:
    heading = "✓ Task finished · Transfer complete"
    if snapshot.status in {RunStatus.CANCELLED, RunStatus.INTERRUPTED, RunStatus.FAILED}:
        heading = "■ Transfer interrupted"
    failed_items = [item for item in snapshot.skipped_items if item.reason.startswith("Failed:")]
    skipped_items = [item for item in snapshot.skipped_items if not item.reason.startswith("Failed:")]
    if failed_items and snapshot.status is RunStatus.COMPLETED:
        heading = "⚠ Task finished · Some messages failed"
    processed = snapshot.completed + snapshot.skipped + snapshot.failed + snapshot.filtered
    lines = [
        f"{heading}",
        "",
        f"<b><i>{html_escape(snapshot.label)}</i></b>",
        "",
        "<b><i>Route:</i></b>",
        f"<b>Source:</b> {html_escape(snapshot.source_title)}",
        f"<b>To:</b> {html_escape(', '.join(snapshot.destinations) or 'n/a')}",
        "",
        "<b><i>Transfer details:</i></b>",
        f"Mode: <b>{html_escape(snapshot.active_mode)}</b>"
        + (f"  <i>(selected {html_escape(snapshot.mode)})</i>" if snapshot.active_mode != snapshot.mode else ""),
        f"Range: {html_escape(snapshot.range_label)}",
        f"Filter: {html_escape(snapshot.filter_label)}",
        f"Options: {html_escape(snapshot.options_label)}",
        "",
        "<b><i>Summary:</i></b>",
        "<blockquote>"
        f"Messages: <b>{processed} / {snapshot.total}</b>\n"
        f"✓ Completed: {snapshot.completed}\n"
        f"» Skipped: {snapshot.skipped}\n"
        f"✕ Failed: {snapshot.failed}\n"
        f"Filtered out: {snapshot.filtered}\n"
        f"Elapsed: {format_duration(snapshot.elapsed_seconds)}\n"
        f"Data handled: {format_bytes(snapshot.bytes_transferred)}"
        "</blockquote>",
        "",
        f"<b>Next position:</b> {html_escape(snapshot.next_position)}",
    ]
    if snapshot.error:
        lines += ["", f"<b>Error:</b> {html_escape(snapshot.error)}"]
    if snapshot.skipped_list_truncated:
        lines.append("Older skipped items from before this update may be unavailable.")

    report_header = "\n".join(lines)
    if not skipped_items and not failed_items:
        return report_header

    max_message_units = 3500
    reports = []
    current = report_header
    for heading, items in (
        (f"Skipped messages ({len(skipped_items)}):", skipped_items),
        (f"Failed messages ({len(failed_items)}):", failed_items),
    ):
        if not items:
            continue
        section_header = f"<b>{heading}</b>"
        addition = f"\n\n{section_header}"
        if len((current + addition).encode("utf-16-le")) // 2 > max_message_units:
            reports.append(current)
            current = section_header
        else:
            current += addition
        for item in items:
            destination = f" · to {html_escape(item.destination)}" if item.destination else ""
            reason = html_escape(item.reason[:300])
            line = (
                f'• <a href="{html_escape(item.link)}">message {item.message_id}</a>'
                f"{destination}: {reason}"
            )
            addition = "\n" + line
            if len((current + addition).encode("utf-16-le")) // 2 > max_message_units:
                reports.append(current)
                current = f"<b>{heading} continued</b>"
            current += addition
    if current:
        reports.append(current)
    return reports
