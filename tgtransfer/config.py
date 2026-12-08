from __future__ import annotations

import os
import math
from dataclasses import dataclass, field
from pathlib import Path


class ConfigError(RuntimeError):
    pass


PROJECT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_DOWNLOAD_DIR = PROJECT_DIR / "temp"


def _project_path(raw: str, default: Path) -> str:
    value = Path(raw).expanduser() if raw.strip() else default
    if not value.is_absolute():
        value = PROJECT_DIR / value
    resolved = value.resolve()
    project_root = PROJECT_DIR.resolve()
    try:
        inside_project = os.path.commonpath((str(project_root), str(resolved))) == str(project_root)
    except ValueError:
        inside_project = False
    if not inside_project or resolved == project_root:
        raise ConfigError("DOWNLOAD_DIR must be a subfolder inside the pyro-forward project")
    return str(resolved)


def _env_int(env: dict[str, str], name: str, default: int | None = None) -> int:
    raw = env.get(name, "").strip()
    if not raw:
        if default is None:
            raise ConfigError(f"{name} is required")
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer") from exc


def _env_float(env: dict[str, str], name: str, default: float) -> float:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a number") from exc


def _env_bool(env: dict[str, str], name: str, default: bool) -> bool:
    raw = env.get(name, "").strip().lower()
    if not raw:
        return default
    return raw in {"1", "true", "yes", "on"}


def _parse_ids(raw: str, name: str) -> frozenset[int]:
    values: set[int] = set()
    for part in raw.replace(";", ",").split(","):
        part = part.strip()
        if not part:
            continue
        try:
            values.add(int(part))
        except ValueError as exc:
            raise ConfigError(f"{name} contains a non-numeric Telegram ID") from exc
    return frozenset(values)


@dataclass(frozen=True)
class Settings:
    api_id: int
    api_hash: str
    bot_token: str
    mongo_uri: str
    mongo_db: str
    session_encryption_key: str
    admin_ids: frozenset[int] = frozenset()
    contact_url: str = "https://t.me/"
    log_channel_id: int | None = None
    health_host: str = "0.0.0.0"
    health_port: int = 8080
    instance_lock_file: str = "/tmp/tgtransfer.lock"
    download_dir: str = str(DEFAULT_DOWNLOAD_DIR)
    fetch_window: int = 100
    # One GetMessages batch at a time avoids rate-limit bursts on large ranges.
    metadata_concurrency: int = 1
    metadata_request_interval: float = 8.0
    default_retry_count: int = 3
    default_delay_seconds: float = 0.0
    max_concurrent_tasks: int = 3
    progress_edit_interval: float = 5.0
    progress_chat_interval: float = 2.0
    floodwait_margin: float = 2.0
    scheduler_interval: float = 5.0
    log_forward_interval: float = 10.0
    parallel_min_file_size: int = 10 * 1024 * 1024
    parallel_workers: int = 16
    # Chunk downloads from 1 MiB to avoid slow single-connection transfers.
    download_parallel_min_file_size: int = 1 * 1024 * 1024
    download_parallel_workers: int = 8
    download_prefetch_workers: int = 10
    upload_parallel_workers: int = 16
    upload_parallel_connections: int = 4
    chunk_part_size: int = 512 * 1024
    chunk_operation_timeout: float = 600.0
    chunk_stall_timeout: float = 900.0
    # Telegram media requests can legitimately take several minutes on a busy DC.
    download_request_timeout: float = 900.0
    # Pace new GetFile requests to avoid Telegram chunk-level FloodWait bursts.
    download_request_interval: float = 0.25
    download_speculative_retries: bool = False
    download_straggler_delay: float = 8.0
    download_recovery_retry_delay: float = 5.0
    mongo_timeout_ms: int = 5000
    log_level: str = "INFO"
    log_file: str = "logs/tgtransfer.log"
    version: str = "1.0.0"
    extra: dict[str, str] = field(default_factory=dict, compare=False)

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None, load_file: bool = True) -> "Settings":
        if load_file:
            try:
                from dotenv import load_dotenv

                load_dotenv(override=False)
            except ImportError:
                pass
        env = dict(os.environ if env is None else env)
        admin_raw = env.get("ADMIN_IDS", "")
        log_channel = env.get("LOG_CHANNEL_ID", "").strip()
        key_file = env.get("SESSION_KEY_FILE", "").strip()
        key = env.get("SESSION_ENCRYPTION_KEY", "").strip()
        if not key and key_file:
            path = Path(key_file)
            if not path.exists():
                raise ConfigError("SESSION_KEY_FILE does not exist")
            key = path.read_text(encoding="utf-8").strip()
        if not key:
            raise ConfigError("SESSION_ENCRYPTION_KEY or SESSION_KEY_FILE is required")
        return cls(
            api_id=_env_int(env, "API_ID"),
            api_hash=env.get("API_HASH", "").strip() or _missing("API_HASH"),
            bot_token=env.get("BOT_TOKEN", "").strip() or _missing("BOT_TOKEN"),
            mongo_uri=env.get("MONGO_URI", "").strip() or _missing("MONGO_URI"),
            mongo_db=env.get("MONGO_DB", "tgtransfer").strip() or "tgtransfer",
            session_encryption_key=key,
            admin_ids=_parse_ids(admin_raw, "ADMIN_IDS"),
            contact_url=env.get("CONTACT_URL", "https://t.me/").strip() or "https://t.me/",
            log_channel_id=int(log_channel) if log_channel else None,
            health_host=env.get("HEALTH_HOST", "0.0.0.0").strip(),
            health_port=_env_int(env, "HEALTH_PORT", _env_int(env, "PORT", 8080)),
            instance_lock_file=env.get("INSTANCE_LOCK_FILE", "/tmp/tgtransfer.lock").strip(),
            download_dir=_project_path(env.get("DOWNLOAD_DIR", "temp"), DEFAULT_DOWNLOAD_DIR),
            fetch_window=_env_int(env, "FETCH_WINDOW", 100),
            metadata_concurrency=_env_int(env, "METADATA_CONCURRENCY", 1),
            metadata_request_interval=_env_float(env, "METADATA_REQUEST_INTERVAL", 8.0),
            default_retry_count=_env_int(env, "DEFAULT_RETRY_COUNT", 3),
            default_delay_seconds=_env_float(env, "DEFAULT_DELAY_SECONDS", 0.0),
            max_concurrent_tasks=_env_int(env, "MAX_CONCURRENT_TASKS", 3),
            progress_edit_interval=_env_float(env, "PROGRESS_EDIT_INTERVAL", 5.0),
            progress_chat_interval=_env_float(env, "PROGRESS_CHAT_INTERVAL", 2.0),
            floodwait_margin=_env_float(env, "FLOODWAIT_MARGIN", 2.0),
            scheduler_interval=_env_float(env, "SCHEDULER_INTERVAL", 5.0),
            log_forward_interval=_env_float(env, "LOG_FORWARD_INTERVAL", 10.0),
            parallel_min_file_size=_env_int(
                env,
                "DOWNLOAD_PARALLEL_MIN",
                _env_int(env, "PARALLEL_MIN_FILE_SIZE", 10 * 1024 * 1024),
            ),
            parallel_workers=_env_int(
                env,
                "UPLOAD_PARALLEL_WORKERS",
                _env_int(env, "PARALLEL_WORKERS", 16),
            ),
            download_parallel_min_file_size=_env_int(
                env,
                "DOWNLOAD_PARALLEL_MIN",
                _env_int(env, "PARALLEL_MIN_FILE_SIZE", 1 * 1024 * 1024),
            ),
            download_parallel_workers=_env_int(
                env,
                "DOWNLOAD_PARALLEL_WORKERS",
                _env_int(env, "PARALLEL_WORKERS", 8),
            ),
            download_prefetch_workers=_env_int(env, "DOWNLOAD_PREFETCH_WORKERS", 10),
            upload_parallel_workers=_env_int(
                env,
                "UPLOAD_PARALLEL_WORKERS",
                _env_int(env, "PARALLEL_WORKERS", 16),
            ),
            upload_parallel_connections=_env_int(env, "UPLOAD_PARALLEL_CONNECTIONS", 4),
            chunk_part_size=_env_int(env, "CHUNK_PART_SIZE", 512 * 1024),
            chunk_operation_timeout=_env_float(env, "CHUNK_OPERATION_TIMEOUT", 600.0),
            chunk_stall_timeout=_env_float(env, "CHUNK_STALL_TIMEOUT", 900.0),
            download_request_timeout=_env_float(env, "DOWNLOAD_REQUEST_TIMEOUT", 900.0),
            download_request_interval=_env_float(env, "DOWNLOAD_REQUEST_INTERVAL", 0.25),
            download_speculative_retries=_env_bool(
                env, "DOWNLOAD_SPECULATIVE_RETRIES", False
            ),
            download_straggler_delay=_env_float(env, "DOWNLOAD_STRAGGLER_DELAY", 8.0),
            download_recovery_retry_delay=_env_float(
                env, "DOWNLOAD_RECOVERY_RETRY_DELAY", 5.0
            ),
            mongo_timeout_ms=_env_int(env, "MONGO_TIMEOUT_MS", 5000),
            log_level=env.get("LOG_LEVEL", "INFO").strip() or "INFO",
            log_file=env.get("LOG_FILE", "logs/tgtransfer.log").strip(),
        )

    def validate(self) -> None:
        for name in (
            "chunk_operation_timeout", "chunk_stall_timeout", "scheduler_interval",
            "progress_edit_interval", "progress_chat_interval",
            "log_forward_interval",
        ):
            value = getattr(self, name)
            if not math.isfinite(value) or value <= 0:
                raise ConfigError(f"{name.upper()} must be a positive finite number")
        for name in ("default_delay_seconds", "floodwait_margin"):
            value = getattr(self, name)
            if not math.isfinite(value) or value < 0:
                raise ConfigError(f"{name.upper()} must be a non-negative finite number")
        if self.default_delay_seconds > 3600:
            raise ConfigError("DEFAULT_DELAY_SECONDS must be at most 3600")
        if self.api_id <= 0:
            raise ConfigError("API_ID must be positive")
        if not self.api_hash:
            raise ConfigError("API_HASH is required")
        if not self.bot_token:
            raise ConfigError("BOT_TOKEN is required")
        if not self.mongo_uri:
            raise ConfigError("MONGO_URI is required")
        if not self.session_encryption_key:
            raise ConfigError("SESSION_ENCRYPTION_KEY is required")
        if self.fetch_window < 1 or self.fetch_window > 10000:
            raise ConfigError("FETCH_WINDOW must be between 1 and 10000")
        if not 1 <= self.metadata_concurrency <= 8:
            raise ConfigError("METADATA_CONCURRENCY must be between 1 and 8")
        if not 0 <= self.metadata_request_interval <= 10:
            raise ConfigError("METADATA_REQUEST_INTERVAL must be between 0 and 10 seconds")
        if self.default_retry_count < 0 or self.default_retry_count > 10:
            raise ConfigError("DEFAULT_RETRY_COUNT must be between 0 and 10")
        if not 1 <= self.upload_parallel_workers <= 100:
            raise ConfigError("UPLOAD_PARALLEL_WORKERS must be between 1 and 100")
        if not 1 <= self.upload_parallel_connections <= 4:
            raise ConfigError("UPLOAD_PARALLEL_CONNECTIONS must be between 1 and 4")
        if not 1 <= self.download_parallel_workers <= 16:
            raise ConfigError("DOWNLOAD_PARALLEL_WORKERS must be between 1 and 16")
        if not 1 <= self.download_prefetch_workers <= 10:
            raise ConfigError("DOWNLOAD_PREFETCH_WORKERS must be between 1 and 10")
        if self.chunk_part_size < 4096 or self.chunk_part_size > 4 * 1024 * 1024:
            raise ConfigError("CHUNK_PART_SIZE must be between 4096 and 4194304")
        if not 1 <= self.download_request_timeout <= 900:
            raise ConfigError("DOWNLOAD_REQUEST_TIMEOUT must be between 1 and 900 seconds")
        if not 0 <= self.download_request_interval <= 5:
            raise ConfigError("DOWNLOAD_REQUEST_INTERVAL must be between 0 and 5 seconds")
        if not 1 <= self.download_straggler_delay <= 900:
            raise ConfigError("DOWNLOAD_STRAGGLER_DELAY must be between 1 and 900 seconds")
        if not 1 <= self.download_recovery_retry_delay <= 900:
            raise ConfigError("DOWNLOAD_RECOVERY_RETRY_DELAY must be between 1 and 900 seconds")
        if not 1 <= self.max_concurrent_tasks <= 10:
            raise ConfigError("MAX_CONCURRENT_TASKS must be between 1 and 10")
        if not 1 <= self.health_port <= 65535:
            raise ConfigError("HEALTH_PORT is invalid")


def _missing(name: str) -> str:
    raise ConfigError(f"{name} is required")
