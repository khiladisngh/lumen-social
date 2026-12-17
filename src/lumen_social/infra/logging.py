from __future__ import annotations

import logging
from typing import Any, cast

import structlog
from pydantic import SecretStr

_SENSITIVE_KEY_PARTS = (
    "secret",
    "token",
    "password",
    "passwd",
    "api_key",
    "apikey",
    "fernet_key",
    "master_key",
    "private_key",
    "access_key",
    "authorization",
    "credential",
    "cookie",
    "database_url",
)
_REDACTED = "***REDACTED***"


def _is_sensitive_key(key: str) -> bool:
    lowered = key.lower()
    return any(part in lowered for part in _SENSITIVE_KEY_PARTS)


def _scrub_value(value: Any, *, key: str | None = None) -> Any:
    if isinstance(value, SecretStr):
        return _REDACTED
    if key is not None and _is_sensitive_key(key):
        return _REDACTED
    if isinstance(value, dict):
        return {str(k): _scrub_value(v, key=str(k)) for k, v in value.items()}
    if isinstance(value, list):
        return [_scrub_value(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_scrub_value(item) for item in value)
    return value


def _enforce_non_empty_error(
    _logger: Any,
    method_name: str,
    event_dict: structlog.types.EventDict,
) -> structlog.types.EventDict:
    if method_name in {"error", "critical", "exception"}:
        event_text = str(event_dict.get("event", "")).strip()
        if not event_text:
            raise ValueError("error detail must be non-empty")
        if "detail" in event_dict:
            detail = event_dict["detail"]
            if detail is None or detail == "" or detail == {}:
                raise ValueError("error detail must be non-empty")
    return event_dict


def _redact_secrets(
    _logger: Any,
    _method_name: str,
    event_dict: structlog.types.EventDict,
) -> structlog.types.EventDict:
    return cast(structlog.types.EventDict, _scrub_value(dict(event_dict)))


def configure_logging(level: str = "INFO") -> None:
    """Configure structured JSON logging with secret redaction and non-empty error checks."""
    level_num = logging.getLevelNamesMapping().get(level.upper(), logging.INFO)
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            _enforce_non_empty_error,
            _redact_secrets,
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(sort_keys=True),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(level_num),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=False,
    )


def get_logger(name: str) -> structlog.typing.FilteringBoundLogger:
    """Return a bound structlog logger tagged with module name."""
    return cast(structlog.typing.FilteringBoundLogger, structlog.get_logger(logger_name=name))
