from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
from cryptography.fernet import Fernet
from pydantic import SecretStr, ValidationError

from lumen_social.infra.config import load_settings
from lumen_social.infra.crypto import (
    InvalidToken,
    TokenCipher,
    decrypt_secret,
    encrypt_secret,
    validate_fernet_key,
)
from lumen_social.infra.db.health import normalize_async_database_url
from lumen_social.infra.logging import configure_logging, get_logger

_VALID_DB_URL = "postgresql+psycopg://lumen_dev:db-secret-pass@127.0.0.1:5432/lumen_social_test"
_VALID_JWT = "super-secret-jwt-key-minimum-32-bytes!!"
_VALID_WEBHOOK = "super-secret-webhook-key-min-32-bytes!!"


def _set_valid_env(monkeypatch: pytest.MonkeyPatch) -> str:
    fernet_key = Fernet.generate_key().decode("ascii")
    monkeypatch.setenv("LUMEN_SOCIAL_DATABASE_URL", _VALID_DB_URL)
    monkeypatch.setenv("LUMEN_SOCIAL_JWT_SECRET", _VALID_JWT)
    monkeypatch.setenv("LUMEN_SOCIAL_FERNET_KEY", fernet_key)
    monkeypatch.setenv("LUMEN_SOCIAL_WEBHOOK_SECRET", _VALID_WEBHOOK)
    return fernet_key


def test_settings_fails_closed_without_or_invalid_database_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_valid_env(monkeypatch)
    monkeypatch.delenv("LUMEN_SOCIAL_DATABASE_URL", raising=False)
    with pytest.raises(ValidationError):
        load_settings()

    monkeypatch.setenv("LUMEN_SOCIAL_DATABASE_URL", "not-a-dsn")
    with pytest.raises(ValidationError):
        load_settings()


def test_settings_fails_closed_without_or_short_jwt_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_valid_env(monkeypatch)
    monkeypatch.delenv("LUMEN_SOCIAL_JWT_SECRET", raising=False)
    with pytest.raises(ValidationError):
        load_settings()

    monkeypatch.setenv("LUMEN_SOCIAL_JWT_SECRET", "too-short")
    with pytest.raises(ValidationError):
        load_settings()


def test_settings_fails_closed_without_or_invalid_fernet_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_valid_env(monkeypatch)
    monkeypatch.delenv("LUMEN_SOCIAL_FERNET_KEY", raising=False)
    with pytest.raises(ValidationError):
        load_settings()

    bad_key = "not-a-valid-fernet-key-do-not-leak-me"
    monkeypatch.setenv("LUMEN_SOCIAL_FERNET_KEY", bad_key)
    with pytest.raises(ValidationError) as exc_info:
        load_settings()
    assert bad_key not in str(exc_info.value)


def test_settings_fails_closed_without_or_short_webhook_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_valid_env(monkeypatch)
    monkeypatch.delenv("LUMEN_SOCIAL_WEBHOOK_SECRET", raising=False)
    with pytest.raises(ValidationError):
        load_settings()

    monkeypatch.setenv("LUMEN_SOCIAL_WEBHOOK_SECRET", "short-webhook")
    with pytest.raises(ValidationError):
        load_settings()


def test_settings_loads_valid_env_and_redacts_secrets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fernet_key = _set_valid_env(monkeypatch)
    settings = load_settings()
    assert settings.environment == "dev"
    assert settings.log_level == "INFO"
    rendered = repr(settings) + settings.model_dump_json()
    for secret in ("db-secret-pass", _VALID_JWT, fernet_key, _VALID_WEBHOOK):
        assert secret not in rendered


def test_token_cipher_roundtrip_and_tamper_rejection() -> None:
    key1 = Fernet.generate_key().decode("ascii")
    key2 = Fernet.generate_key().decode("ascii")
    cipher1 = TokenCipher(SecretStr(key1))
    cipher2 = TokenCipher(key2)

    plaintext = "oauth-refresh-token-with-unicode-λ"
    ct1 = cipher1.encrypt(plaintext)
    ct2 = cipher1.encrypt(plaintext)
    assert isinstance(ct1, bytes)
    assert ct1 != ct2
    assert cipher1.decrypt(ct1) == plaintext
    assert cipher1.decrypt(ct1.decode("ascii")) == plaintext
    assert decrypt_secret(encrypt_secret(plaintext, key1), key1) == plaintext

    assert key1 not in repr(cipher1)
    assert plaintext not in repr(cipher1)

    with pytest.raises(InvalidToken):
        cipher2.decrypt(ct1)

    tampered = ct1[:-4] + b"AAAA"
    with pytest.raises(InvalidToken):
        cipher1.decrypt(tampered)

    with pytest.raises(InvalidToken):
        cipher1.decrypt("non-ascii-λ")

    with pytest.raises(ValueError, match="must not be empty"):
        validate_fernet_key("   ")
    with pytest.raises(ValueError, match="valid ASCII"):
        validate_fernet_key("bad-key-λ")


def test_normalize_async_database_url() -> None:
    assert (
        normalize_async_database_url("postgres://u:p@host:5432/db")
        == "postgresql+psycopg://u:p@host:5432/db"
    )
    assert (
        normalize_async_database_url("postgresql://u:p@host:5432/db")
        == "postgresql+psycopg://u:p@host:5432/db"
    )
    assert (
        normalize_async_database_url("postgresql+psycopg2://u:p@host:5432/db")
        == "postgresql+psycopg://u:p@host:5432/db"
    )
    assert (
        normalize_async_database_url("postgresql+psycopg://u:p@host:5432/db")
        == "postgresql+psycopg://u:p@host:5432/db"
    )


def test_structlog_emits_correlation_id_redacts_secrets_and_rejects_empty_error(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging("INFO")
    log = get_logger("test").bind(correlation_id="corr-social-1")
    with pytest.raises(ValueError, match="error detail must be non-empty"):
        log.error("")
    with pytest.raises(ValueError, match="error detail must be non-empty"):
        log.error("db_ping_failed", detail="")

    log.error(
        "db_ping_failed",
        detail="timeout",
        jwt_secret="super-secret-jwt",
        fernet_key="super-secret-fernet",
        webhook_secret="super-secret-webhook",
        access_token="oauth-bearer-xyz",
        database_url="postgresql+psycopg://u:pw@host:5432/db",
        nested={"credentials": SecretStr("nested-secret")},
    )
    out = capsys.readouterr().out.strip()
    record = json.loads(out)
    assert record["correlation_id"] == "corr-social-1"
    assert record["detail"] == "timeout"
    assert record["jwt_secret"] == "***REDACTED***"
    assert record["fernet_key"] == "***REDACTED***"
    assert record["webhook_secret"] == "***REDACTED***"
    assert record["access_token"] == "***REDACTED***"
    assert record["database_url"] == "***REDACTED***"
    assert record["nested"]["credentials"] == "***REDACTED***"
    for leaked in (
        "super-secret-jwt",
        "super-secret-fernet",
        "super-secret-webhook",
        "oauth-bearer-xyz",
        "u:pw@host",
        "nested-secret",
    ):
        assert leaked not in out


def test_tach_blocks_domain_importing_infra(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parents[2]
    tach_exe = Path(sys.executable).with_name("tach.exe")
    if not tach_exe.exists():
        tach_exe = Path(sys.executable).with_name("tach")

    live_res = subprocess.run(
        [str(tach_exe), "check"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert live_res.returncode == 0, live_res.stdout + live_res.stderr

    src_root = tmp_path / "src"
    (src_root / "lumen_social" / "domain").mkdir(parents=True)
    (src_root / "lumen_social" / "infra").mkdir(parents=True)
    (src_root / "lumen_social" / "__init__.py").write_text("", encoding="utf-8")
    (src_root / "lumen_social" / "infra" / "__init__.py").write_text("", encoding="utf-8")
    (src_root / "lumen_social" / "infra" / "db.py").write_text("X = 1\n", encoding="utf-8")
    (src_root / "lumen_social" / "domain" / "__init__.py").write_text(
        "from lumen_social.infra.db import X\n",
        encoding="utf-8",
    )
    (tmp_path / "tach.toml").write_text(
        (
            'source_roots = ["src"]\n'
            "forbid_circular_dependencies = true\n"
            "[[modules]]\n"
            'path = "lumen_social.domain"\n'
            "depends_on = []\n"
            "[[modules]]\n"
            'path = "lumen_social.infra"\n'
            'depends_on = ["lumen_social.domain"]\n'
        ),
        encoding="utf-8",
    )
    bad_res = subprocess.run(
        [str(tach_exe), "check"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert bad_res.returncode != 0
