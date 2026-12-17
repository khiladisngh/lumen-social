from __future__ import annotations

from typing import Literal

from pydantic import SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from lumen_social.infra.crypto import validate_fernet_key


class Settings(BaseSettings):
    """Fail-closed runtime configuration loaded from LUMEN_SOCIAL_* environment variables."""

    model_config = SettingsConfigDict(
        env_prefix="LUMEN_SOCIAL_",
        extra="forbid",
        frozen=True,
        hide_input_in_errors=True,
    )

    database_url: SecretStr
    jwt_secret: SecretStr
    fernet_key: SecretStr
    webhook_secret: SecretStr
    environment: Literal["dev", "test", "prod"] = "dev"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"

    @field_validator("database_url")
    @classmethod
    def _validate_database_url(cls, value: SecretStr) -> SecretStr:
        raw = value.get_secret_value().strip()
        if not raw:
            raise ValueError("LUMEN_SOCIAL_DATABASE_URL must not be empty")
        if "://" not in raw:
            raise ValueError("LUMEN_SOCIAL_DATABASE_URL must be a valid SQLAlchemy/Postgres DSN")
        return value

    @field_validator("jwt_secret")
    @classmethod
    def _validate_jwt_secret(cls, value: SecretStr) -> SecretStr:
        raw = value.get_secret_value().strip()
        if len(raw) < 32:
            raise ValueError("LUMEN_SOCIAL_JWT_SECRET must be at least 32 characters")
        return value

    @field_validator("fernet_key")
    @classmethod
    def _validate_fernet_key(cls, value: SecretStr) -> SecretStr:
        validate_fernet_key(value.get_secret_value())
        return value

    @field_validator("webhook_secret")
    @classmethod
    def _validate_webhook_secret(cls, value: SecretStr) -> SecretStr:
        raw = value.get_secret_value().strip()
        if len(raw) < 32:
            raise ValueError("LUMEN_SOCIAL_WEBHOOK_SECRET must be at least 32 characters")
        return value


def load_settings() -> Settings:
    """Instantiate Settings from process environment, failing closed on missing config."""
    return Settings()  # type: ignore[call-arg]
