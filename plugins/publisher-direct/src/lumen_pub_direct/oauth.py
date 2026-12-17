"""Async OAuth2 helpers, credential resolution, and shared safety guardrails."""

from __future__ import annotations

import base64
import hashlib
import re
import secrets
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlencode

import httpx
from pydantic import BaseModel, ConfigDict, Field, SecretStr

from lumen_social.domain.publishing import (
    assert_safe_youtube_target,
    validate_text_limits,
)
from lumen_social.domain.types import (
    GateRejectedError,
    Platform,
    Provider,
    assert_clean_public_text,
    require_strict_bool,
)
from lumen_social.sdk.manifest import PluginError, validate_safe_url

GOOGLE_AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth"
GOOGLE_TOKEN_URL = "https://oauth2.googleapis.com/token"  # noqa: S105
YOUTUBE_CHANNELS_URL = "https://www.googleapis.com/youtube/v3/channels"

DEFAULT_META_GRAPH_VERSION = "v26.0"

THREADS_AUTH_URL = "https://threads.net/oauth/authorize"
THREADS_TOKEN_URL = "https://graph.threads.net/oauth/access_token"  # noqa: S105
THREADS_LONG_TOKEN_URL = "https://graph.threads.net/access_token"  # noqa: S105
THREADS_REFRESH_URL = "https://graph.threads.net/refresh_access_token"  # noqa: S105
THREADS_ME_URL = "https://graph.threads.net/v1.0/me"

YOUTUBE_SCOPES: tuple[str, ...] = (
    "https://www.googleapis.com/auth/youtube.upload",
    "https://www.googleapis.com/auth/youtube.force-ssl",
    "https://www.googleapis.com/auth/youtube.readonly",
    "https://www.googleapis.com/auth/yt-analytics.readonly",
    "https://www.googleapis.com/auth/yt-analytics-monetary.readonly",
)

META_SCOPES: tuple[str, ...] = (
    "pages_show_list",
    "pages_read_engagement",
    "pages_manage_posts",
    "read_insights",
    "instagram_basic",
    "instagram_content_publish",
    "instagram_manage_insights",
    "instagram_manage_comments",
    "business_management",
)

THREADS_SCOPES: tuple[str, ...] = (
    "threads_basic",
    "threads_content_publish",
    "threads_manage_replies",
    "threads_read_replies",
    "threads_manage_insights",
    "threads_delete",
)

_URL_RE = re.compile(r"https?://[^\s'\"<>]+", re.IGNORECASE)
_SENSITIVE_PARAM_RE = re.compile(
    r"(?i)\b("
    r"access_token|refresh_token|client_secret|fb_exchange_token|"
    r"X-Amz-Signature|X-Amz-Credential|X-Amz-Security-Token|X-Amz-Algorithm|"
    r"AWSAccessKeyId|Signature|Expires|token|secret"
    r")=[^&\s'\"<>]+"
)
_GRAPH_VERSION_RE = re.compile(r"^v\d+\.\d+$")


class DirectPublisherError(PluginError):
    """Structured error from a direct platform publisher (never leaks secrets or signed URLs)."""

    def __init__(
        self,
        message: str,
        *,
        platform: Platform | None = None,
        status_code: int | None = None,
        retryable: bool = False,
        quota_exceeded: bool = False,
    ) -> None:
        super().__init__(message)
        self.platform = platform
        self.status_code = status_code
        self.retryable = retryable
        self.quota_exceeded = quota_exceeded


class OAuthExchangeError(PluginError):
    """Raised when an OAuth provider rejects connect, exchange, or refresh (scrubbed)."""

    def __init__(
        self,
        message: str,
        *,
        provider: Provider | None = None,
        status_code: int | None = None,
        needs_reauth: bool = False,
    ) -> None:
        super().__init__(message)
        self.provider = provider
        self.status_code = status_code
        self.needs_reauth = needs_reauth


class OAuthConnectStart(BaseModel):
    """Authorization URL and CSRF/PKCE state returned to start an OAuth connect flow."""

    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)

    provider: Provider
    authorization_url: str = Field(min_length=1)
    state: str = Field(min_length=1)
    redirect_uri: str = Field(min_length=1)
    scopes: tuple[str, ...] = ()
    code_verifier: SecretStr | None = None


class OAuthTokenBundle(BaseModel):
    """Decrypted OAuth token payload wrapped in SecretStr so tokens never leak in repr/JSON."""

    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)

    provider: Provider
    access_token: SecretStr
    refresh_token: SecretStr | None = None
    token_type: str = Field(default="Bearer", min_length=1)
    scopes: tuple[str, ...] = ()
    expires_at: datetime | None = None
    refresh_expires_at: datetime | None = None


class GoogleChannelConnectResult(BaseModel):
    """Verified YouTube channel identity and OAuth tokens after Google code exchange."""

    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)

    platform: Platform = Platform.YOUTUBE
    external_account_id: str = Field(min_length=1)
    display_name: str = Field(min_length=1)
    handle: str = ""
    tokens: OAuthTokenBundle


class DiscoveredMetaPage(BaseModel):
    """Facebook Page and optional linked Instagram Professional account returned by Meta OAuth."""

    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)

    page_id: str = Field(min_length=1)
    page_name: str = ""
    page_access_token: SecretStr
    ig_user_id: str = ""
    ig_username: str = ""
    ig_name: str = ""


class MetaConnectResult(BaseModel):
    """Long-lived Meta user token and discovered Facebook Pages / IG accounts."""

    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)

    user_tokens: OAuthTokenBundle
    pages: tuple[DiscoveredMetaPage, ...] = ()
    selected_page: DiscoveredMetaPage | None = None


class ThreadsConnectResult(BaseModel):
    """Verified Threads user identity and long-lived token bundle after code exchange."""

    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)

    platform: Platform = Platform.THREADS
    external_account_id: str = Field(min_length=1)
    display_name: str = Field(min_length=1)
    handle: str = ""
    tokens: OAuthTokenBundle


type TokenRefreshCallback = Callable[
    [Platform, Mapping[str, object]],
    Awaitable[str | OAuthTokenBundle],
]


def sanitize_error_text(
    text: str,
    *,
    extra_redactions: Iterable[str] = (),
) -> str:
    """Scrub presigned URLs, OAuth tokens, and query secrets from error strings."""
    cleaned = text
    for secret in extra_redactions:
        if secret:
            cleaned = cleaned.replace(secret, "[REDACTED]")
    cleaned = _URL_RE.sub("[REDACTED_URL]", cleaned)
    cleaned = _SENSITIVE_PARAM_RE.sub(r"\1=[REDACTED]", cleaned)
    return " ".join(cleaned.split())


def validate_graph_version(graph_version: str) -> str:
    """Ensure a Meta Graph API version token matches `v<major>.<minor>`."""
    cleaned = graph_version.strip()
    if _GRAPH_VERSION_RE.fullmatch(cleaned) is None:
        raise ValueError(f"Invalid Meta Graph API version {graph_version!r}; expected 'vXX.Y'")
    return cleaned


def generate_state_token() -> str:
    """Generate a high-entropy OAuth CSRF state token."""
    return secrets.token_urlsafe(24)


def generate_pkce_pair() -> tuple[str, str]:
    """Generate an RFC 7636 S256 PKCE `(code_verifier, code_challenge)` pair."""
    verifier = secrets.token_urlsafe(48)
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return verifier, challenge


def _pkce_challenge(verifier: str) -> str:
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def _utc_now(now: datetime | None = None) -> datetime:
    current = now or datetime.now(UTC)
    if current.tzinfo is None or current.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    return current.astimezone(UTC)


def _expires_at(seconds: int, *, now: datetime | None = None) -> datetime:
    return (_utc_now(now) + timedelta(seconds=seconds)).replace(microsecond=0)


def _parse_optional_datetime(raw: object) -> datetime | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        if raw.tzinfo is None or raw.utcoffset() is None:
            return raw.replace(tzinfo=UTC)
        return raw.astimezone(UTC)
    if isinstance(raw, str) and raw.strip():
        parsed = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            return parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)
    return None


def unwrap_secret_str(value: object) -> str:
    """Return a stripped plaintext string from either `str` or `pydantic.SecretStr`."""
    if isinstance(value, SecretStr):
        return value.get_secret_value().strip()
    if isinstance(value, str):
        return value.strip()
    return ""


def collect_credential_secrets(credentials: Mapping[str, object]) -> tuple[str, ...]:
    """Collect sensitive credential strings to scrub from outbound error messages."""
    secret_keys = (
        "access_token",
        "page_access_token",
        "refresh_token",
        "client_secret",
        "app_secret",
        "raw_token",
    )
    values: list[str] = []
    for key in secret_keys:
        val = unwrap_secret_str(credentials.get(key))
        if val:
            values.append(val)
    return tuple(values)


async def resolve_access_token(
    platform: Platform,
    credentials: Mapping[str, object],
    *,
    preferred_keys: Sequence[str] = ("access_token",),
    refresh_callback: TokenRefreshCallback | None = None,
    refresh_margin_seconds: int = 120,
    now: datetime | None = None,
) -> str:
    """Resolve an active access token from decrypted credentials or invoke refresh_callback."""
    current_now = _utc_now(now)
    expires_at = _parse_optional_datetime(credentials.get("expires_at"))
    is_expired = expires_at is not None and expires_at <= current_now + timedelta(
        seconds=refresh_margin_seconds
    )

    token = ""
    for key in preferred_keys:
        candidate = unwrap_secret_str(credentials.get(key))
        if candidate:
            token = candidate
            break

    if token and not is_expired:
        return token

    if refresh_callback is not None:
        refreshed = await refresh_callback(platform, credentials)
        if isinstance(refreshed, OAuthTokenBundle):
            resolved = refreshed.access_token.get_secret_value().strip()
        else:
            resolved = unwrap_secret_str(refreshed)
        if not resolved:
            raise OAuthExchangeError(
                f"Refresh callback returned an empty token for {platform.value}",
                needs_reauth=True,
            )
        return resolved

    if is_expired:
        raise OAuthExchangeError(
            f"Access token for {platform.value} is expired and no refresh callback was supplied",
            needs_reauth=True,
        )
    raise OAuthExchangeError(
        f"Missing access token in credentials for {platform.value}",
        needs_reauth=True,
    )


def assert_comment_reply_approved(
    *,
    human_approved: bool,
    approved_by_actor: str | None = None,
    platform: Platform,
    reply_text: str,
) -> str:
    """Enforce strict-bool human approval, zero AI attribution, and text limits on replies."""
    approved = require_strict_bool(human_approved, field="human_approved")
    if not approved:
        raise GateRejectedError(
            f"Public {platform.value} comment reply requires explicit human approval "
            "(human_approved=True)."
        )
    if approved_by_actor is not None and not approved_by_actor.strip():
        raise GateRejectedError("approved_by_actor must be non-empty when provided.")
    cleaned = reply_text.strip()
    if not cleaned:
        raise ValueError("Comment reply text must not be empty.")
    assert_clean_public_text(cleaned, field="reply_text")
    validate_text_limits(platform, text=cleaned)
    return cleaned


def raise_for_meta_error(
    resp: httpx.Response,
    *,
    platform: Platform,
    action: str,
    extra_redactions: Iterable[str] = (),
) -> None:
    """Raise a scrubbed DirectPublisherError for Meta Graph or Threads HTTP failures."""
    if resp.status_code < 400:
        return
    body = sanitize_error_text(resp.text, extra_redactions=extra_redactions)[:600]
    quota = (
        resp.status_code == 429 or '"code":4' in body or '"code":17' in body or '"code":32' in body
    )
    retryable = quota or resp.status_code >= 500
    raise DirectPublisherError(
        f"Meta {action} failed (HTTP {resp.status_code}): {body}",
        platform=platform,
        status_code=resp.status_code,
        retryable=retryable,
        quota_exceeded=quota,
    )


def _raise_for_oauth_error(
    resp: httpx.Response,
    *,
    provider: Provider,
    step: str,
    extra_redactions: Iterable[str] = (),
) -> None:
    if resp.status_code < 400:
        return
    detail = sanitize_error_text(resp.text, extra_redactions=extra_redactions)[:500]
    needs_reauth = resp.status_code in {400, 401} and (
        "invalid_grant" in detail
        or "expired" in detail.lower()
        or "revoked" in detail.lower()
        or '"code":190' in detail
    )
    raise OAuthExchangeError(
        f"{step} failed (HTTP {resp.status_code}): {detail}",
        provider=provider,
        status_code=resp.status_code,
        needs_reauth=needs_reauth,
    )


def _parse_json_object(
    resp: httpx.Response,
    *,
    provider: Provider,
    step: str,
    extra_redactions: Iterable[str] = (),
) -> dict[str, Any]:
    try:
        parsed = resp.json()
    except ValueError as exc:
        detail = sanitize_error_text(str(exc), extra_redactions=extra_redactions)
        raise OAuthExchangeError(
            f"{step} returned invalid JSON: {detail}",
            provider=provider,
            status_code=resp.status_code,
        ) from None
    if not isinstance(parsed, dict):
        raise OAuthExchangeError(
            f"{step} returned non-object JSON payload",
            provider=provider,
            status_code=resp.status_code,
        )
    return parsed


def _require_non_empty(value: str, *, field: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"Field {field!r} must not be empty")
    return cleaned


# ---------------------------------------------------------------------------
# Google / YouTube OAuth2 Helpers
# ---------------------------------------------------------------------------


def build_google_connect_url(
    *,
    client_id: str,
    redirect_uri: str,
    state: str | None = None,
    scopes: Sequence[str] = YOUTUBE_SCOPES,
    auth_uri: str = GOOGLE_AUTH_URL,
    code_verifier: str | None = None,
) -> OAuthConnectStart:
    """Build a Google/YouTube OAuth2 PKCE authorization URL with offline refresh consent."""
    clean_client_id = _require_non_empty(client_id, field="client_id")
    validate_safe_url(redirect_uri, allow_http=True)
    validate_safe_url(auth_uri, allow_http=True)
    scope_tuple = tuple(s.strip() for s in scopes if s.strip())
    if not scope_tuple:
        raise ValueError("scopes must not be empty")

    oauth_state = state.strip() if state and state.strip() else generate_state_token()
    if code_verifier is not None and code_verifier.strip():
        verifier = code_verifier.strip()
        challenge = _pkce_challenge(verifier)
    else:
        verifier, challenge = generate_pkce_pair()

    params = {
        "client_id": clean_client_id,
        "redirect_uri": redirect_uri,
        "response_type": "code",
        "scope": " ".join(scope_tuple),
        "access_type": "offline",
        "prompt": "consent select_account",
        "include_granted_scopes": "true",
        "state": oauth_state,
        "code_challenge": challenge,
        "code_challenge_method": "S256",
    }
    return OAuthConnectStart(
        provider=Provider.GOOGLE,
        authorization_url=f"{auth_uri}?{urlencode(params)}",
        state=oauth_state,
        redirect_uri=redirect_uri,
        scopes=scope_tuple,
        code_verifier=SecretStr(verifier),
    )


async def exchange_google_code(
    *,
    client_id: str,
    client_secret: str,
    code: str,
    redirect_uri: str,
    code_verifier: str = "",
    expected_channel_id: str | None = None,
    blocked_channel_ids: Iterable[str] = (),
    extra_blocked_titles: Iterable[str] = (),
    token_uri: str = GOOGLE_TOKEN_URL,
    channels_url: str = YOUTUBE_CHANNELS_URL,
    transport: httpx.AsyncBaseTransport | None = None,
    timeout_seconds: float = 20.0,
    now: datetime | None = None,
) -> GoogleChannelConnectResult:
    """Exchange Google auth code, verify channel identity, and hard-block personal YT."""
    clean_client_id = _require_non_empty(client_id, field="client_id")
    clean_secret = _require_non_empty(client_secret, field="client_secret")
    clean_code = _require_non_empty(code, field="code")
    validate_safe_url(redirect_uri, allow_http=True)
    validate_safe_url(token_uri, allow_http=True)
    validate_safe_url(channels_url, allow_http=True)

    redactions = [clean_secret, clean_code]
    if code_verifier.strip():
        redactions.append(code_verifier.strip())

    form_data: dict[str, str] = {
        "code": clean_code,
        "client_id": clean_client_id,
        "client_secret": clean_secret,
        "redirect_uri": redirect_uri,
        "grant_type": "authorization_code",
    }
    if code_verifier.strip():
        form_data["code_verifier"] = code_verifier.strip()

    try:
        async with httpx.AsyncClient(
            transport=transport,
            timeout=httpx.Timeout(timeout_seconds),
        ) as client:
            tok_resp = await client.post(token_uri, data=form_data)
            _raise_for_oauth_error(
                tok_resp,
                provider=Provider.GOOGLE,
                step="Google token exchange",
                extra_redactions=redactions,
            )
            tok_data = _parse_json_object(
                tok_resp,
                provider=Provider.GOOGLE,
                step="Google token exchange",
                extra_redactions=redactions,
            )
            access_token = str(tok_data.get("access_token") or "").strip()
            if not access_token:
                raise OAuthExchangeError(
                    "Google token exchange omitted access_token",
                    provider=Provider.GOOGLE,
                )
            refresh_token = str(tok_data.get("refresh_token") or "").strip()
            redactions.append(access_token)
            if refresh_token:
                redactions.append(refresh_token)

            expires_in = int(tok_data.get("expires_in", 3500))
            granted_scopes = tuple(str(tok_data.get("scope", "")).split()) or YOUTUBE_SCOPES

            ch_resp = await client.get(
                channels_url,
                params={"part": "snippet,status", "mine": "true"},
                headers={"Authorization": f"Bearer {access_token}"},
            )
            _raise_for_oauth_error(
                ch_resp,
                provider=Provider.GOOGLE,
                step="YouTube channel lookup",
                extra_redactions=redactions,
            )
            ch_payload = _parse_json_object(
                ch_resp,
                provider=Provider.GOOGLE,
                step="YouTube channel lookup",
                extra_redactions=redactions,
            )
    except httpx.HTTPError as exc:
        detail = sanitize_error_text(str(exc), extra_redactions=redactions)
        raise OAuthExchangeError(
            f"Google OAuth transport error: {detail}",
            provider=Provider.GOOGLE,
        ) from None

    items = ch_payload.get("items") or []
    if not isinstance(items, list) or not items:
        raise OAuthExchangeError(
            "Selected Google account has no YouTube channel (`items` empty).",
            provider=Provider.GOOGLE,
        )
    channel_obj = items[0]
    channel_id = str(channel_obj.get("id") or "").strip()
    snippet = channel_obj.get("snippet") or {}
    channel_title = str(snippet.get("title") or "").strip()
    handle = str(snippet.get("customUrl") or "").strip()

    assert_safe_youtube_target(
        channel_title,
        channel_id,
        handle=handle,
        expected_channel_id=expected_channel_id,
        extra_blocked_titles=extra_blocked_titles,
        blocked_channel_ids=blocked_channel_ids,
    )

    tokens = OAuthTokenBundle(
        provider=Provider.GOOGLE,
        access_token=SecretStr(access_token),
        refresh_token=SecretStr(refresh_token) if refresh_token else None,
        token_type=str(tok_data.get("token_type") or "Bearer"),
        scopes=granted_scopes,
        expires_at=_expires_at(expires_in, now=now),
    )
    return GoogleChannelConnectResult(
        external_account_id=channel_id,
        display_name=channel_title or channel_id,
        handle=handle,
        tokens=tokens,
    )


async def refresh_google_token(
    *,
    client_id: str,
    client_secret: str,
    refresh_token: str,
    token_uri: str = GOOGLE_TOKEN_URL,
    transport: httpx.AsyncBaseTransport | None = None,
    timeout_seconds: float = 20.0,
    now: datetime | None = None,
) -> OAuthTokenBundle:
    """Refresh an expired Google/YouTube OAuth2 access token using a refresh_token."""
    clean_client_id = _require_non_empty(client_id, field="client_id")
    clean_secret = _require_non_empty(client_secret, field="client_secret")
    clean_refresh = _require_non_empty(refresh_token, field="refresh_token")
    validate_safe_url(token_uri, allow_http=True)

    redactions = (clean_secret, clean_refresh)
    try:
        async with httpx.AsyncClient(
            transport=transport,
            timeout=httpx.Timeout(timeout_seconds),
        ) as client:
            resp = await client.post(
                token_uri,
                data={
                    "client_id": clean_client_id,
                    "client_secret": clean_secret,
                    "refresh_token": clean_refresh,
                    "grant_type": "refresh_token",
                },
            )
            _raise_for_oauth_error(
                resp,
                provider=Provider.GOOGLE,
                step="Google token refresh",
                extra_redactions=redactions,
            )
            data = _parse_json_object(
                resp,
                provider=Provider.GOOGLE,
                step="Google token refresh",
                extra_redactions=redactions,
            )
    except httpx.HTTPError as exc:
        detail = sanitize_error_text(str(exc), extra_redactions=redactions)
        raise OAuthExchangeError(
            f"Google token refresh transport error: {detail}",
            provider=Provider.GOOGLE,
        ) from None

    new_access = str(data.get("access_token") or "").strip()
    if not new_access:
        raise OAuthExchangeError(
            "Google token refresh omitted access_token",
            provider=Provider.GOOGLE,
            needs_reauth=True,
        )
    new_refresh = str(data.get("refresh_token") or "").strip() or clean_refresh
    expires_in = int(data.get("expires_in", 3500))
    scopes = tuple(str(data.get("scope", "")).split())
    return OAuthTokenBundle(
        provider=Provider.GOOGLE,
        access_token=SecretStr(new_access),
        refresh_token=SecretStr(new_refresh),
        token_type=str(data.get("token_type") or "Bearer"),
        scopes=scopes,
        expires_at=_expires_at(expires_in, now=now),
    )


# ---------------------------------------------------------------------------
# Meta (Facebook Pages + Instagram Professional) OAuth2 Helpers
# ---------------------------------------------------------------------------


def build_meta_connect_url(
    *,
    app_id: str,
    redirect_uri: str,
    state: str | None = None,
    scopes: Sequence[str] = META_SCOPES,
    graph_version: str = DEFAULT_META_GRAPH_VERSION,
) -> OAuthConnectStart:
    """Build a Meta Facebook Login dialog URL covering Facebook Pages and Instagram."""
    clean_app_id = _require_non_empty(app_id, field="app_id")
    version = validate_graph_version(graph_version)
    validate_safe_url(redirect_uri, allow_http=True)
    scope_tuple = tuple(s.strip() for s in scopes if s.strip())
    if not scope_tuple:
        raise ValueError("scopes must not be empty")

    oauth_state = state.strip() if state and state.strip() else generate_state_token()
    params = {
        "client_id": clean_app_id,
        "redirect_uri": redirect_uri,
        "state": oauth_state,
        "scope": ",".join(scope_tuple),
        "response_type": "code",
    }
    return OAuthConnectStart(
        provider=Provider.META,
        authorization_url=f"https://www.facebook.com/{version}/dialog/oauth?{urlencode(params)}",
        state=oauth_state,
        redirect_uri=redirect_uri,
        scopes=scope_tuple,
    )


async def exchange_meta_code(
    *,
    app_id: str,
    app_secret: str,
    code: str,
    redirect_uri: str,
    expected_page_id: str | None = None,
    expected_ig_user_id: str | None = None,
    graph_version: str = DEFAULT_META_GRAPH_VERSION,
    transport: httpx.AsyncBaseTransport | None = None,
    timeout_seconds: float = 20.0,
    now: datetime | None = None,
) -> MetaConnectResult:
    """Exchange Meta code for a long-lived user token and discover linked Pages + IG accounts."""
    clean_app_id = _require_non_empty(app_id, field="app_id")
    clean_secret = _require_non_empty(app_secret, field="app_secret")
    clean_code = _require_non_empty(code, field="code")
    version = validate_graph_version(graph_version)
    validate_safe_url(redirect_uri, allow_http=True)
    graph_base = f"https://graph.facebook.com/{version}"

    redactions = [clean_secret, clean_code]
    raw_pages: list[dict[str, Any]] = []
    try:
        async with httpx.AsyncClient(
            transport=transport,
            timeout=httpx.Timeout(timeout_seconds),
        ) as client:
            short_resp = await client.get(
                f"{graph_base}/oauth/access_token",
                params={
                    "client_id": clean_app_id,
                    "client_secret": clean_secret,
                    "redirect_uri": redirect_uri,
                    "code": clean_code,
                },
            )
            _raise_for_oauth_error(
                short_resp,
                provider=Provider.META,
                step="Meta short token exchange",
                extra_redactions=redactions,
            )
            short_data = _parse_json_object(
                short_resp,
                provider=Provider.META,
                step="Meta short token exchange",
                extra_redactions=redactions,
            )
            short_token = str(short_data.get("access_token") or "").strip()
            if not short_token:
                raise OAuthExchangeError(
                    "Meta short token exchange omitted access_token",
                    provider=Provider.META,
                )
            redactions.append(short_token)

            long_resp = await client.get(
                f"{graph_base}/oauth/access_token",
                params={
                    "grant_type": "fb_exchange_token",
                    "client_id": clean_app_id,
                    "client_secret": clean_secret,
                    "fb_exchange_token": short_token,
                },
            )
            _raise_for_oauth_error(
                long_resp,
                provider=Provider.META,
                step="Meta long-lived token exchange",
                extra_redactions=redactions,
            )
            long_data = _parse_json_object(
                long_resp,
                provider=Provider.META,
                step="Meta long-lived token exchange",
                extra_redactions=redactions,
            )
            user_token = str(long_data.get("access_token") or "").strip()
            if not user_token:
                raise OAuthExchangeError(
                    "Meta long-lived token exchange omitted access_token",
                    provider=Provider.META,
                )
            redactions.append(user_token)
            expires_in = int(long_data.get("expires_in", 60 * 86400))

            next_url: str | None = f"{graph_base}/me/accounts"
            next_params: dict[str, str] | None = {
                "fields": "id,name,access_token,instagram_business_account{id,username,name}",
                "limit": "100",
                "access_token": user_token,
            }
            while next_url:
                pages_resp = await client.get(next_url, params=next_params)
                _raise_for_oauth_error(
                    pages_resp,
                    provider=Provider.META,
                    step="Meta pages lookup",
                    extra_redactions=redactions,
                )
                pdata = _parse_json_object(
                    pages_resp,
                    provider=Provider.META,
                    step="Meta pages lookup",
                    extra_redactions=redactions,
                )
                page_items = pdata.get("data") or []
                if isinstance(page_items, list):
                    raw_pages.extend(item for item in page_items if isinstance(item, dict))
                paging = pdata.get("paging")
                raw_next = paging.get("next") if isinstance(paging, dict) else None
                next_url = str(raw_next) if isinstance(raw_next, str) and raw_next else None
                next_params = None
    except httpx.HTTPError as exc:
        detail = sanitize_error_text(str(exc), extra_redactions=redactions)
        raise OAuthExchangeError(
            f"Meta OAuth transport error: {detail}",
            provider=Provider.META,
        ) from None

    discovered: list[DiscoveredMetaPage] = []
    for page in raw_pages:
        ig = page.get("instagram_business_account")
        ig_dict = ig if isinstance(ig, dict) else {}
        page_token = str(page.get("access_token") or "").strip()
        page_id = str(page.get("id") or "").strip()
        if not page_id or not page_token:
            continue
        discovered.append(
            DiscoveredMetaPage(
                page_id=page_id,
                page_name=str(page.get("name") or ""),
                page_access_token=SecretStr(page_token),
                ig_user_id=str(ig_dict.get("id") or ""),
                ig_username=str(ig_dict.get("username") or ""),
                ig_name=str(ig_dict.get("name") or ""),
            )
        )

    selected: DiscoveredMetaPage | None = None
    exp_page = (expected_page_id or "").strip()
    exp_ig = (expected_ig_user_id or "").strip()
    if exp_page:
        matched = [item for item in discovered if item.page_id == exp_page]
        if not matched:
            found = ", ".join(f"{item.page_name} ({item.page_id})" for item in discovered) or "none"
            raise GateRejectedError(f"Expected Facebook Page {exp_page!r}, found: {found}")
        selected = matched[0]
    elif len(discovered) == 1:
        selected = discovered[0]

    if selected is not None and exp_ig and selected.ig_user_id != exp_ig:
        raise GateRejectedError(
            f"Expected linked Instagram account {exp_ig!r}, got {selected.ig_user_id!r}"
        )

    user_tokens = OAuthTokenBundle(
        provider=Provider.META,
        access_token=SecretStr(user_token),
        scopes=META_SCOPES,
        expires_at=_expires_at(expires_in, now=now),
    )
    return MetaConnectResult(
        user_tokens=user_tokens,
        pages=tuple(discovered),
        selected_page=selected,
    )


async def refresh_meta_user_token(
    *,
    app_id: str,
    app_secret: str,
    user_access_token: str,
    graph_version: str = DEFAULT_META_GRAPH_VERSION,
    transport: httpx.AsyncBaseTransport | None = None,
    timeout_seconds: float = 20.0,
    now: datetime | None = None,
) -> OAuthTokenBundle:
    """Exchange a valid Meta long-lived user token for a refreshed long-lived user token."""
    clean_app_id = _require_non_empty(app_id, field="app_id")
    clean_secret = _require_non_empty(app_secret, field="app_secret")
    clean_token = _require_non_empty(user_access_token, field="user_access_token")
    version = validate_graph_version(graph_version)
    graph_base = f"https://graph.facebook.com/{version}"

    redactions = (clean_secret, clean_token)
    try:
        async with httpx.AsyncClient(
            transport=transport,
            timeout=httpx.Timeout(timeout_seconds),
        ) as client:
            resp = await client.get(
                f"{graph_base}/oauth/access_token",
                params={
                    "grant_type": "fb_exchange_token",
                    "client_id": clean_app_id,
                    "client_secret": clean_secret,
                    "fb_exchange_token": clean_token,
                },
            )
            _raise_for_oauth_error(
                resp,
                provider=Provider.META,
                step="Meta token refresh",
                extra_redactions=redactions,
            )
            data = _parse_json_object(
                resp,
                provider=Provider.META,
                step="Meta token refresh",
                extra_redactions=redactions,
            )
    except httpx.HTTPError as exc:
        detail = sanitize_error_text(str(exc), extra_redactions=redactions)
        raise OAuthExchangeError(
            f"Meta token refresh transport error: {detail}",
            provider=Provider.META,
        ) from None

    new_token = str(data.get("access_token") or "").strip()
    if not new_token:
        raise OAuthExchangeError(
            "Meta token refresh omitted access_token",
            provider=Provider.META,
            needs_reauth=True,
        )
    expires_in = int(data.get("expires_in", 60 * 86400))
    return OAuthTokenBundle(
        provider=Provider.META,
        access_token=SecretStr(new_token),
        scopes=META_SCOPES,
        expires_at=_expires_at(expires_in, now=now),
    )


# ---------------------------------------------------------------------------
# Threads OAuth2 Helpers
# ---------------------------------------------------------------------------


def build_threads_connect_url(
    *,
    app_id: str,
    redirect_uri: str,
    state: str | None = None,
    scopes: Sequence[str] = THREADS_SCOPES,
    auth_uri: str = THREADS_AUTH_URL,
) -> OAuthConnectStart:
    """Build a Meta Threads OAuth2 authorization URL."""
    clean_app_id = _require_non_empty(app_id, field="app_id")
    validate_safe_url(redirect_uri, allow_http=True)
    validate_safe_url(auth_uri, allow_http=True)
    scope_tuple = tuple(s.strip() for s in scopes if s.strip())
    if not scope_tuple:
        raise ValueError("scopes must not be empty")

    oauth_state = state.strip() if state and state.strip() else generate_state_token()
    params = {
        "client_id": clean_app_id,
        "redirect_uri": redirect_uri,
        "scope": ",".join(scope_tuple),
        "response_type": "code",
        "state": oauth_state,
    }
    return OAuthConnectStart(
        provider=Provider.THREADS,
        authorization_url=f"{auth_uri}?{urlencode(params)}",
        state=oauth_state,
        redirect_uri=redirect_uri,
        scopes=scope_tuple,
    )


async def exchange_threads_code(
    *,
    app_id: str,
    app_secret: str,
    code: str,
    redirect_uri: str,
    expected_threads_user_id: str | None = None,
    token_url: str = THREADS_TOKEN_URL,
    long_token_url: str = THREADS_LONG_TOKEN_URL,
    me_url: str = THREADS_ME_URL,
    transport: httpx.AsyncBaseTransport | None = None,
    timeout_seconds: float = 20.0,
    now: datetime | None = None,
) -> ThreadsConnectResult:
    """Exchange Threads auth code for a long-lived token and verify Threads profile identity."""
    clean_app_id = _require_non_empty(app_id, field="app_id")
    clean_secret = _require_non_empty(app_secret, field="app_secret")
    clean_code = _require_non_empty(code.split("#", 1)[0], field="code")
    validate_safe_url(redirect_uri, allow_http=True)
    validate_safe_url(token_url, allow_http=True)
    validate_safe_url(long_token_url, allow_http=True)
    validate_safe_url(me_url, allow_http=True)

    redactions = [clean_secret, clean_code]
    try:
        async with httpx.AsyncClient(
            transport=transport,
            timeout=httpx.Timeout(timeout_seconds),
        ) as client:
            short_resp = await client.post(
                token_url,
                data={
                    "client_id": clean_app_id,
                    "client_secret": clean_secret,
                    "grant_type": "authorization_code",
                    "redirect_uri": redirect_uri,
                    "code": clean_code,
                },
            )
            _raise_for_oauth_error(
                short_resp,
                provider=Provider.THREADS,
                step="Threads short token exchange",
                extra_redactions=redactions,
            )
            short_data = _parse_json_object(
                short_resp,
                provider=Provider.THREADS,
                step="Threads short token exchange",
                extra_redactions=redactions,
            )
            short_token = str(short_data.get("access_token") or "").strip()
            if not short_token:
                raise OAuthExchangeError(
                    "Threads short token exchange omitted access_token",
                    provider=Provider.THREADS,
                )
            redactions.append(short_token)

            long_resp = await client.get(
                long_token_url,
                params={
                    "grant_type": "th_exchange_token",
                    "client_secret": clean_secret,
                    "access_token": short_token,
                },
            )
            _raise_for_oauth_error(
                long_resp,
                provider=Provider.THREADS,
                step="Threads long-lived token exchange",
                extra_redactions=redactions,
            )
            long_data = _parse_json_object(
                long_resp,
                provider=Provider.THREADS,
                step="Threads long-lived token exchange",
                extra_redactions=redactions,
            )
            long_token = str(long_data.get("access_token") or "").strip()
            if not long_token:
                raise OAuthExchangeError(
                    "Threads long-lived token exchange omitted access_token",
                    provider=Provider.THREADS,
                )
            redactions.append(long_token)
            expires_in = int(long_data.get("expires_in", 60 * 86400))

            me_resp = await client.get(
                me_url,
                params={"fields": "id,username,name", "access_token": long_token},
            )
            _raise_for_oauth_error(
                me_resp,
                provider=Provider.THREADS,
                step="Threads profile lookup",
                extra_redactions=redactions,
            )
            me = _parse_json_object(
                me_resp,
                provider=Provider.THREADS,
                step="Threads profile lookup",
                extra_redactions=redactions,
            )
    except httpx.HTTPError as exc:
        detail = sanitize_error_text(str(exc), extra_redactions=redactions)
        raise OAuthExchangeError(
            f"Threads OAuth transport error: {detail}",
            provider=Provider.THREADS,
        ) from None

    threads_id = str(me.get("id") or "").strip()
    if not threads_id:
        raise OAuthExchangeError(
            "Threads profile lookup omitted user id",
            provider=Provider.THREADS,
        )
    exp_id = (expected_threads_user_id or "").strip()
    if exp_id and threads_id != exp_id:
        raise GateRejectedError(f"Expected Threads user {exp_id!r}, got {threads_id!r}")

    username = str(me.get("username") or "").strip()
    display_name = str(me.get("name") or username or threads_id).strip()
    tokens = OAuthTokenBundle(
        provider=Provider.THREADS,
        access_token=SecretStr(long_token),
        scopes=THREADS_SCOPES,
        expires_at=_expires_at(expires_in, now=now),
    )
    return ThreadsConnectResult(
        external_account_id=threads_id,
        display_name=display_name,
        handle=f"@{username}" if username else "",
        tokens=tokens,
    )


async def refresh_threads_token(
    *,
    access_token: str,
    refresh_url: str = THREADS_REFRESH_URL,
    transport: httpx.AsyncBaseTransport | None = None,
    timeout_seconds: float = 20.0,
    now: datetime | None = None,
) -> OAuthTokenBundle:
    """Refresh an active long-lived Meta Threads OAuth2 access token."""
    clean_token = _require_non_empty(access_token, field="access_token")
    validate_safe_url(refresh_url, allow_http=True)

    redactions = (clean_token,)
    try:
        async with httpx.AsyncClient(
            transport=transport,
            timeout=httpx.Timeout(timeout_seconds),
        ) as client:
            resp = await client.get(
                refresh_url,
                params={"grant_type": "th_refresh_token", "access_token": clean_token},
            )
            _raise_for_oauth_error(
                resp,
                provider=Provider.THREADS,
                step="Threads token refresh",
                extra_redactions=redactions,
            )
            data = _parse_json_object(
                resp,
                provider=Provider.THREADS,
                step="Threads token refresh",
                extra_redactions=redactions,
            )
    except httpx.HTTPError as exc:
        detail = sanitize_error_text(str(exc), extra_redactions=redactions)
        raise OAuthExchangeError(
            f"Threads token refresh transport error: {detail}",
            provider=Provider.THREADS,
        ) from None

    new_token = str(data.get("access_token") or "").strip()
    if not new_token:
        raise OAuthExchangeError(
            "Threads token refresh omitted access_token",
            provider=Provider.THREADS,
            needs_reauth=True,
        )
    expires_in = int(data.get("expires_in", 60 * 86400))
    return OAuthTokenBundle(
        provider=Provider.THREADS,
        access_token=SecretStr(new_token),
        scopes=THREADS_SCOPES,
        expires_at=_expires_at(expires_in, now=now),
    )
