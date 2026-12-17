from __future__ import annotations

from enum import StrEnum
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from lumen_social.domain.types import DomainError, Platform


class PluginError(DomainError):
    """Base error for plugin registration, lookup, validation, and lifecycle failures."""


class PluginConformanceError(PluginError):
    """Raised when a plugin violates its declared Protocol or SDK contract."""


class PluginKind(StrEnum):
    """The three extensible plugin roles supported by Lumen Social."""

    STUDIO_PROVIDER = "studio_provider"
    PUBLISHER = "publisher"
    ANALYTICS_PROVIDER = "analytics_provider"


class SidecarTransport(StrEnum):
    """Supported process/service boundary transports for external plugins."""

    HTTP_OPENAPI = "http_openapi"
    MCP_STREAMABLE_HTTP = "mcp_streamable_http"
    CLI_JSON = "cli_json"


def validate_safe_url(
    url: str,
    *,
    allow_http: bool = True,
) -> tuple[str, str, int | None]:
    """Validate a credential-free, fragment-free, whitespace-free http(s) URL.

    Returns the normalized ``(scheme, hostname, port)`` origin tuple or raises ``ValueError``.
    """
    if not url or url.strip() != url or not url.isprintable() or any(ch.isspace() for ch in url):
        raise ValueError(
            "Sidecar URL must be non-empty, printable, and free of whitespace characters"
        )
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError as exc:
        raise ValueError(f"Invalid sidecar URL {url!r}: {exc}") from exc

    allowed_schemes = {"https", "http"} if allow_http else {"https"}
    if parsed.scheme not in allowed_schemes:
        expected = "http(s)" if allow_http else "https"
        raise ValueError(f"URL must use {expected} scheme, got {url!r}")
    if not parsed.hostname:
        raise ValueError(f"URL must include a hostname, got {url!r}")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("URL must not contain embedded user credentials")
    if parsed.fragment:
        raise ValueError("URL must not contain a fragment")

    return parsed.scheme, parsed.hostname.lower(), port


def validate_safe_webhook_url(
    webhook_url: str,
    *,
    sidecar_url: str | None = None,
) -> str:
    """Ensure webhook targets use HTTPS unless sharing the configured sidecar origin."""
    target_origin = validate_safe_url(webhook_url, allow_http=True)
    if target_origin[0] == "https":
        return webhook_url
    if sidecar_url is not None:
        sidecar_origin = validate_safe_url(sidecar_url, allow_http=True)
        if target_origin == sidecar_origin:
            return webhook_url
    raise ValueError(
        "Webhook target URL must use https unless it matches the configured sidecar origin"
    )


def _validate_header_name(value: str, *, field: str) -> str:
    cleaned = value.strip()
    if (
        not cleaned
        or cleaned != value
        or not value.isprintable()
        or any(c.isspace() for c in value)
    ):
        raise ValueError(f"Header name {field!r} must be a printable token without whitespace")
    return value


class SidecarSpec(BaseModel):
    """Boundary contract for out-of-process HTTP, MCP, or CLI sidecar plugins."""

    model_config = ConfigDict(frozen=True)

    transport: SidecarTransport
    endpoint: str = Field(min_length=1)
    auth_header: str = Field(default="Authorization", min_length=1)
    hmac_header: str = Field(default="X-Lumen-Signature-256", min_length=1)
    timeout_seconds: float = Field(default=30.0, gt=0.0, le=600.0)

    @field_validator("auth_header")
    @classmethod
    def _check_auth_header(cls, value: str) -> str:
        return _validate_header_name(value, field="auth_header")

    @field_validator("hmac_header")
    @classmethod
    def _check_hmac_header(cls, value: str) -> str:
        return _validate_header_name(value, field="hmac_header")

    @model_validator(mode="after")
    def _validate_endpoint(self) -> SidecarSpec:
        cleaned = self.endpoint.strip()
        if not cleaned:
            raise ValueError("Sidecar endpoint must be non-empty")
        if cleaned != self.endpoint:
            raise ValueError("Sidecar endpoint must not have leading or trailing whitespace")
        if not self.endpoint.isprintable():
            raise ValueError("Sidecar endpoint must contain only printable characters")

        if self.transport in {
            SidecarTransport.HTTP_OPENAPI,
            SidecarTransport.MCP_STREAMABLE_HTTP,
        }:
            validate_safe_url(cleaned, allow_http=True)
        elif self.transport == SidecarTransport.CLI_JSON:
            if ".." in cleaned:
                raise ValueError(f"Path traversal forbidden in CLI endpoint: {self.endpoint!r}")
            if any(ch.isspace() for ch in cleaned):
                raise ValueError(f"CLI endpoint must not contain whitespace: {self.endpoint!r}")
        return self


class PluginManifest(BaseModel):
    """Declarative metadata identifying a Lumen Social plugin and its boundary."""

    model_config = ConfigDict(frozen=True)

    plugin_id: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9_-]*$")
    kind: PluginKind
    version: str = Field(min_length=1)
    display_name: str = Field(min_length=1)
    description: str = ""
    supported_platforms: tuple[Platform, ...] = ()
    required_capabilities: list[str] = Field(default_factory=list)
    sidecar: SidecarSpec | None = None
    metadata: dict[str, object] = Field(default_factory=dict)
