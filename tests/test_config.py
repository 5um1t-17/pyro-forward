from __future__ import annotations

import pytest
from cryptography.fernet import Fernet

from tgtransfer.config import ConfigError, Settings


def _env(tmp_path, **overrides):
    env = {
        "API_ID": "123",
        "API_HASH": "abcdef",
        "BOT_TOKEN": "1:token",
        "MONGO_URI": "mongodb://localhost:27017",
        "SESSION_ENCRYPTION_KEY": Fernet.generate_key().decode(),
        "ADMIN_IDS": "1, 2;3",
    }
    env.update(overrides)
    return env


def test_settings_from_env(tmp_path):
    settings = Settings.from_env(_env(tmp_path), load_file=False)
    assert settings.api_id == 123
    assert settings.admin_ids == frozenset({1, 2, 3})
    assert settings.scheduler_interval == 5
    settings.validate()


def test_missing_secret_is_rejected(tmp_path):
    with pytest.raises(ConfigError):
        Settings.from_env(_env(tmp_path, BOT_TOKEN=""), load_file=False)


def test_key_file_support(tmp_path):
    key_file = tmp_path / "key"
    key_file.write_text(Fernet.generate_key().decode())
    env = _env(tmp_path)
    env.pop("SESSION_ENCRYPTION_KEY")
    settings = Settings.from_env(env | {"SESSION_KEY_FILE": str(key_file)}, load_file=False)
    assert settings.session_encryption_key


def test_performance_defaults_use_effective_worker_limits(tmp_path):
    settings = Settings.from_env(_env(tmp_path), load_file=False)
    assert settings.download_parallel_workers == 8
    assert settings.download_prefetch_workers == 5
    assert settings.upload_parallel_workers == 16
    assert settings.metadata_concurrency == 1
    assert settings.default_delay_seconds == 0
    assert settings.chunk_stall_timeout == 900
    assert settings.download_request_timeout == 900
    assert settings.download_request_interval == .25
    assert settings.download_speculative_retries is False
    assert settings.download_straggler_delay == 8
    assert settings.download_recovery_retry_delay == 5


def test_download_recovery_delays_are_configurable_and_bounded(tmp_path):
    settings = Settings.from_env(
        _env(
            tmp_path,
            DOWNLOAD_STRAGGLER_DELAY="45",
            DOWNLOAD_RECOVERY_RETRY_DELAY="60",
        ),
        load_file=False,
    )
    assert settings.download_straggler_delay == 45
    assert settings.download_recovery_retry_delay == 60
    settings.validate()

    settings = Settings.from_env(
        _env(tmp_path, DOWNLOAD_SPECULATIVE_RETRIES="yes"), load_file=False
    )
    assert settings.download_speculative_retries is True

    for name in ("DOWNLOAD_STRAGGLER_DELAY", "DOWNLOAD_RECOVERY_RETRY_DELAY"):
        for value in ("0", "901"):
            settings = Settings.from_env(_env(tmp_path, **{name: value}), load_file=False)
            with pytest.raises(ConfigError, match=name):
                settings.validate()


def test_download_request_timeout_is_configurable_and_bounded(tmp_path):
    settings = Settings.from_env(
        _env(tmp_path, DOWNLOAD_REQUEST_TIMEOUT="60"), load_file=False
    )
    assert settings.download_request_timeout == 60
    settings.validate()

    for value in ("0", "901"):
        settings = Settings.from_env(
            _env(tmp_path, DOWNLOAD_REQUEST_TIMEOUT=value), load_file=False
        )
        with pytest.raises(ConfigError, match="DOWNLOAD_REQUEST_TIMEOUT"):
            settings.validate()


def test_download_request_interval_is_configurable_and_bounded(tmp_path):
    settings = Settings.from_env(
        _env(tmp_path, DOWNLOAD_REQUEST_INTERVAL="0.2"), load_file=False
    )
    assert settings.download_request_interval == .2
    settings.validate()

    for value in ("-0.1", "5.1"):
        settings = Settings.from_env(
            _env(tmp_path, DOWNLOAD_REQUEST_INTERVAL=value), load_file=False
        )
        with pytest.raises(ConfigError, match="DOWNLOAD_REQUEST_INTERVAL"):
            settings.validate()


def test_upload_connection_setting_is_bounded(tmp_path):
    settings = Settings.from_env(_env(tmp_path, UPLOAD_PARALLEL_CONNECTIONS='4'), load_file=False)
    assert settings.upload_parallel_connections == 4
    settings.validate()
    for value in ('0', '5'):
        settings = Settings.from_env(_env(tmp_path, UPLOAD_PARALLEL_CONNECTIONS=value), load_file=False)
        with pytest.raises(ConfigError, match='UPLOAD_PARALLEL_CONNECTIONS'):
            settings.validate()


@pytest.mark.parametrize('value', ['0', '6'])
def test_download_prefetch_workers_are_bounded(tmp_path, value):
    settings = Settings.from_env(_env(tmp_path, DOWNLOAD_PREFETCH_WORKERS=value), load_file=False)
    with pytest.raises(ConfigError, match='DOWNLOAD_PREFETCH_WORKERS'):
        settings.validate()


@pytest.mark.parametrize('value', ['0', '17'])
def test_download_parallel_workers_are_bounded(tmp_path, value):
    settings = Settings.from_env(_env(tmp_path, DOWNLOAD_PARALLEL_WORKERS=value), load_file=False)
    with pytest.raises(ConfigError, match='DOWNLOAD_PARALLEL_WORKERS'):
        settings.validate()
