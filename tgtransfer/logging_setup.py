from __future__ import annotations

import json
import logging
import logging.handlers
import re
import sys
import copy
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SENSITIVE_MARKERS = (
    "session_string",
    "session",
    "otp",
    "password",
    "bot_token",
    "api_hash",
    "encryption_key",
    "mongo_uri",
    "code",
)

_SECRET_PATTERNS = (
    re.compile(r"(?i)(session_string|otp|password|bot_token|api_hash|api_id|token)=([^\s,;]+)"),
    re.compile(r"(?i)(mongodb(?:\+srv)?://[^\s]+)"),
)


def sanitize_text(value: str) -> str:
    result = value
    for pattern in _SECRET_PATTERNS:
        result = pattern.sub(lambda m: f"{m.group(1)}=***" if m.lastindex and m.lastindex > 1 else "***", result)
    return result


class RedactionFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.msg, str):
            record.msg = sanitize_text(record.msg)
        if record.args:
            try:
                record.args = tuple(
                    sanitize_text(arg) if isinstance(arg, str) else arg for arg in record.args
                )
            except TypeError:
                pass
        for key in ("session_string", "otp", "password", "token", "api_hash", "mongo_uri"):
            if hasattr(record, key):
                setattr(record, key, "***")
        return True


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": sanitize_text(record.getMessage()),
        }
        for key, value in record.__dict__.items():
            if key in {
                "args", "asctime", "created", "exc_info", "exc_text", "filename",
                "funcName", "levelname", "levelno", "lineno", "module", "msecs",
                "message", "msg", "name", "pathname", "process", "processName",
                "relativeCreated", "stack_info", "thread", "threadName", "taskName",
            }:
                continue
            if key.startswith("_"):
                continue
            if isinstance(value, (str, int, float, bool)) or value is None:
                payload[key] = sanitize_text(value) if isinstance(value, str) else value
        if record.exc_info:
            payload["exception"] = sanitize_text(self.formatException(record.exc_info))
        return json.dumps(payload, ensure_ascii=False)


class TerminalFormatter(logging.Formatter):
    """Human-readable terminal output matching the Telethon bot's log style."""

    _LOGGER_NAMES = {
        "tgtransfer.app": "bot.main",
        "tgtransfer.engine": "bot.engine",
        "tgtransfer.bot.handlers": "bot.main",
        "tgtransfer.bot.wizard": "bot.transfer",
        "tgtransfer.bot.progress": "bot.transfer",
        "tgtransfer.bot.sender": "bot.handlers",
        "tgtransfer.telegram.gateway": "bot.engine",
        "tgtransfer.telegram.parallel": "bot.engine",
        "tgtransfer.accounts": "bot.accounts",
        "tgtransfer.scheduler": "bot.scheduler",
        "tgtransfer.db": "bot.db",
        "tgtransfer.health": "bot.health",
    }

    def format(self, record: logging.LogRecord) -> str:
        display_record = copy.copy(record)
        display_record.name = self._LOGGER_NAMES.get(
            record.name,
            "bot." + record.name.removeprefix("tgtransfer."),
        )
        return super().format(display_record)


def setup_logging(
    level: str = "INFO",
    log_file: str | None = "logs/tgtransfer.log",
    max_bytes: int = 10 * 1024 * 1024,
    backups: int = 5,
) -> logging.Logger:
    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    for handler in list(root.handlers):
        root.removeHandler(handler)
    redaction = RedactionFilter()
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(
        TerminalFormatter("%(asctime)s %(levelname)-7s %(name)s | %(message)s")
    )
    console.addFilter(redaction)
    root.addHandler(console)
    if log_file:
        path = Path(log_file)
        path.parent.mkdir(parents=True, exist_ok=True)
        rotating = logging.handlers.RotatingFileHandler(
            path, maxBytes=max_bytes, backupCount=backups, encoding="utf-8"
        )
        rotating.setFormatter(JsonFormatter())
        rotating.addFilter(redaction)
        root.addHandler(rotating)
    logging.getLogger("pyrogram").setLevel(logging.WARNING)
    logging.getLogger("motor").setLevel(logging.WARNING)
    logging.getLogger("pymongo").setLevel(logging.WARNING)
    logging.getLogger("aiohttp").setLevel(logging.WARNING)
    return logging.getLogger("tgtransfer")
