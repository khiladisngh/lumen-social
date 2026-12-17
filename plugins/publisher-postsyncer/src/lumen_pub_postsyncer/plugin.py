from __future__ import annotations

import os
import re
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

import httpx

from lumen_social.domain.analytics import AnalyticsSnapshotSpec
from lumen_social.domain.publishing import (
    assert_post_type_matches_platform,
    assert_safe_youtube_target,
    validate_delivery_copy,
)
from lumen_social.domain.types import (
    DeleteFailedError,
    DeliveryState,
    Platform,
    PublisherBackend,
    require_strict_bool,
)
from lumen_social.sdk import (
    PluginError,
    PluginKind,
    PluginManifest,
    PublishReceipt,
    PublishRequest,
    RemoteDeleteReceipt,
    SidecarSpec,
    SidecarTransport,
    validate_safe_url,
)

PLUGIN_ID = "postsyncer"
PLUGIN_VERSION = "0.1.0"
DEFAULT_BASE_URL = "https://postsyncer.com/api/v1"
BASE_URL_ENV = "POSTSYNCER_API_BASE_URL"
TOKEN_ENV = "POSTSYNCER_API_TOKEN"  # noqa: S105
POSTSYNCER_PREFIX = "ps:"

SUPPORTED_PLATFORMS: frozenset[Platform] = frozenset(
    {
        Platform.YOUTUBE,
        Platform.INSTAGRAM,
        Platform.FACEBOOK,
        Platform.THREADS,
    }
)

_PRESIGNED_URL_RE = re.compile(r"https?://[^\s'\"<>]+", re.IGNORECASE)
_ABSENT_STATUSES = frozenset({"deleted", "cancelled", "canceled", "removed", "not_found", "absent"})


def is_postsyncer_post_id(remote_post_id: str) -> bool:
    """Return True if remote_post_id carries the canonical `ps:` prefix."""
    return remote_post_id.strip().startswith(POSTSYNCER_PREFIX)


def make_postsyncer_post_id(raw_id: int | str) -> str:
    """Normalize a PostSyncer post identifier into canonical `ps:<id>` format."""
    cleaned = str(raw_id).strip()
    if not cleaned:
        raise ValueError("PostSyncer post_id must not be empty")
    if cleaned.startswith(POSTSYNCER_PREFIX):
        suffix = cleaned.removeprefix(POSTSYNCER_PREFIX).strip()
        if not suffix:
            raise ValueError("PostSyncer post_id suffix must not be empty")
        return f"{POSTSYNCER_PREFIX}{suffix}"
    return f"{POSTSYNCER_PREFIX}{cleaned}"


def strip_postsyncer_prefix(remote_post_id: str) -> str:
    """Strip the `ps:` prefix to obtain the raw upstream PostSyncer identifier."""
    cleaned = remote_post_id.strip()
    if cleaned.startswith(POSTSYNCER_PREFIX):
        cleaned = cleaned.removeprefix(POSTSYNCER_PREFIX).strip()
    if not cleaned:
        raise ValueError("PostSyncer remote_post_id must not be empty")
    return cleaned


def _scrub_sensitive_text(
    text: str,
    *,
    redactions: Iterable[str] = (),
) -> str:
    cleaned = text
    for secret in redactions:
        if secret:
            cleaned = cleaned.replace(secret, "<redacted>")
    return _PRESIGNED_URL_RE.sub("<redacted-url>", cleaned)


def _safe_int(value: object, *, default: int = 0) -> int:
    if value is None or isinstance(value, bool):
        return default
    if isinstance(value, int):
        return max(0, value)
    if isinstance(value, (float, str)):
        try:
            return max(0, int(value))
        except ValueError:
            return default
    return default


def _safe_decimal(value: object, *, default: Decimal = Decimal("0")) -> Decimal:
    if value is None or isinstance(value, bool):
        return default
    try:
        parsed = Decimal(str(value))
    except InvalidOperation, ValueError:
        return default
    return parsed if parsed >= Decimal("0") else default


def _map_postsyncer_status(raw_status: str, *, draft_mode: bool) -> DeliveryState:
    norm = raw_status.strip().upper()
    if norm in {"PUBLISHED", "POSTED", "LIVE"}:
        return DeliveryState.PUBLISHED
    if norm in {"SCHEDULED", "QUEUED", "PENDING"}:
        return DeliveryState.SCHEDULED
    if norm == "DRAFT":
        return DeliveryState.STAGED
    if norm in {"DELETED", "CANCELLED", "CANCELED", "REMOVED"}:
        return DeliveryState.RECALLED
    if norm in {"FAILED", "ERROR"}:
        raise PluginError(f"PostSyncer returned failed post status: {raw_status!r}")
    return DeliveryState.STAGED if draft_mode else DeliveryState.SCHEDULED


def _unwrap_data(payload: object) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise PluginError("PostSyncer response must be a JSON object")
    inner = payload.get("data")
    if isinstance(inner, dict):
        return inner
    post = payload.get("post")
    if isinstance(post, dict):
        return post
    return payload


class PostSyncerPublisherPlugin:
    """Async httpx PublisherPlugin for PostSyncer media upload, booking, verify, recall, metrics."""

    def __init__(
        self,
        *,
        base_url: str | None = None,
        api_token: str | None = None,
        workspace_id: int | None = None,
        timeout_seconds: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
        blocked_youtube_channel_ids: Iterable[str] = (),
        extra_blocked_youtube_titles: Iterable[str] = (),
    ) -> None:
        raw_url = (base_url or os.environ.get(BASE_URL_ENV) or DEFAULT_BASE_URL).strip()
        validate_safe_url(raw_url, allow_http=True)
        self._base_url = raw_url.rstrip("/")
        self._default_token = (api_token or os.environ.get(TOKEN_ENV) or "").strip()
        self._default_workspace_id = workspace_id
        self._timeout = httpx.Timeout(timeout_seconds)
        self._transport = transport
        self._blocked_yt_ids = frozenset(
            item.strip() for item in blocked_youtube_channel_ids if item.strip()
        )
        self._extra_blocked_yt_titles = tuple(
            item.strip() for item in extra_blocked_youtube_titles if item.strip()
        )
        self._idempotency_cache: dict[str, PublishReceipt] = {}

        self._sidecar = SidecarSpec(
            transport=SidecarTransport.HTTP_OPENAPI,
            endpoint=self._base_url,
            auth_header="Authorization",
            timeout_seconds=timeout_seconds,
        )
        self._manifest = PluginManifest(
            plugin_id=PLUGIN_ID,
            kind=PluginKind.PUBLISHER,
            version=PLUGIN_VERSION,
            display_name="PostSyncer Publisher",
            description=(
                "Async PostSyncer media upload, idempotent ps:<id> booking, status verification, "
                "verified recall, and post/account analytics plugin."
            ),
            supported_platforms=tuple(sorted(SUPPORTED_PLATFORMS, key=lambda p: p.value)),
            required_capabilities=["network:postsyncer"],
            sidecar=self._sidecar,
        )

    def __repr__(self) -> str:
        return f"PostSyncerPublisherPlugin(base_url={self._base_url!r}, token=<redacted>)"

    @property
    def manifest(self) -> PluginManifest:
        return self._manifest

    def backend(self) -> PublisherBackend:
        return PublisherBackend.POSTSYNCER

    def supported_platforms(self) -> frozenset[Platform]:
        return SUPPORTED_PLATFORMS

    # ------------------------------------------------------------------
    # Media upload
    # ------------------------------------------------------------------

    async def upload_media(
        self,
        *,
        workspace_id: int,
        credentials: Mapping[str, object],
        media_bytes: bytes | None = None,
        media_url: str | None = None,
        filename: str = "media.mp4",
        content_type: str = "video/mp4",
    ) -> int:
        """Upload raw media bytes or stage a private transit URL with PostSyncer."""
        if (media_bytes is None) == (media_url is None):
            raise ValueError("Provide exactly one of media_bytes or media_url")
        token = self._resolve_token(credentials)
        redactions = [token]
        if media_url:
            redactions.append(media_url)

        if media_bytes is not None:
            resp = await self._request(
                "POST",
                "/media",
                token=token,
                data={"workspace_id": str(workspace_id)},
                files={"file": (filename, media_bytes, content_type)},
                redactions=redactions,
            )
        else:
            resp = await self._request(
                "POST",
                "/media",
                token=token,
                json_body={
                    "workspace_id": workspace_id,
                    "media_url": media_url,
                    "filename": filename,
                    "content_type": content_type,
                },
                redactions=redactions,
            )

        body = _unwrap_data(self._parse_json(resp, redactions=redactions))
        raw_id = body.get("id") or (
            body.get("media", {}).get("id") if isinstance(body.get("media"), dict) else None
        )
        if raw_id is None or isinstance(raw_id, bool):
            raise PluginError("PostSyncer media upload response missing numeric media id")
        try:
            return int(raw_id)
        except (TypeError, ValueError) as exc:
            raise PluginError("PostSyncer media upload returned non-numeric media id") from exc

    # ------------------------------------------------------------------
    # PublisherPlugin Protocol Implementation
    # ------------------------------------------------------------------

    async def publish_or_schedule(
        self,
        request: PublishRequest,
        *,
        credentials: Mapping[str, object],
        transit_urls: Mapping[str, str] | None = None,
    ) -> PublishReceipt:
        """Validate guardrails, upload media if needed, and idempotently book `ps:<id>`."""
        ai_disclosure = require_strict_bool(request.ai_disclosure, field="ai_disclosure")
        made_for_kids = require_strict_bool(request.made_for_kids, field="made_for_kids")
        draft_mode = require_strict_bool(request.draft_mode, field="draft_mode")

        assert_post_type_matches_platform(request.platform, request.post_type)
        validate_delivery_copy(
            request.platform,
            title=request.title,
            text=request.text,
            tags=request.tags,
        )
        if request.platform == Platform.YOUTUBE:
            self._enforce_youtube_safety(
                external_account_id=request.external_account_id,
                extra=request.extra,
                credentials=credentials,
            )

        cached = self._idempotency_cache.get(request.idempotency_key)
        if cached is not None:
            return cached

        token = self._resolve_token(credentials)
        workspace_id = self._resolve_workspace_id(credentials, request.extra)
        redactions = [token, *(transit_urls.values() if transit_urls else ())]

        media_ids = await self._resolve_media_ids(
            request=request,
            workspace_id=workspace_id,
            credentials=credentials,
            transit_urls=transit_urls,
        )

        schedule_type = "draft" if draft_mode else ("schedule" if request.scheduled_for else "now")
        account_ref: int | str = request.external_account_id
        if request.external_account_id.isdigit():
            account_ref = int(request.external_account_id)

        payload: dict[str, Any] = {
            "workspace_id": workspace_id,
            "schedule_type": schedule_type,
            "idempotency_key": request.idempotency_key,
            "accounts": [
                {
                    "id": account_ref,
                    "platform": request.platform.value,
                    "post_type": request.post_type.value,
                }
            ],
            "content": [
                {
                    "title": request.title,
                    "text": request.text,
                    "tags": list(request.tags),
                    "media": media_ids,
                    "ai_disclosure": ai_disclosure,
                    "made_for_kids": made_for_kids,
                }
            ],
        }
        if request.scheduled_for is not None and not draft_mode:
            payload["schedule_for"] = request.scheduled_for.isoformat()

        resp = await self._request(
            "POST",
            "/posts",
            token=token,
            json_body=payload,
            extra_headers={"Idempotency-Key": request.idempotency_key},
            redactions=redactions,
        )
        post = _unwrap_data(self._parse_json(resp, redactions=redactions))
        raw_post_id = post.get("id")
        if raw_post_id is None or isinstance(raw_post_id, bool) or not str(raw_post_id).strip():
            raise PluginError("PostSyncer create_post response missing post id")

        ps_id = make_postsyncer_post_id(raw_post_id)
        state = _map_postsyncer_status(str(post.get("status", "")), draft_mode=draft_mode)
        remote_url = self._extract_post_url(post, request.platform)
        published_at = datetime.now(UTC) if state == DeliveryState.PUBLISHED else None

        safe_raw: dict[str, object] = {
            "post_id": ps_id,
            "status": str(post.get("status", "")),
            "schedule_type": schedule_type,
            "workspace_id": workspace_id,
            "media_ids": list(media_ids),
        }
        receipt = PublishReceipt(
            state=state,
            remote_post_id=ps_id,
            remote_url=remote_url,
            scheduled_for=request.scheduled_for,
            published_at=published_at,
            ai_disclosure_sent=ai_disclosure,
            raw=safe_raw,
        )
        self._idempotency_cache[request.idempotency_key] = receipt
        return receipt

    async def get_delivery_status(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> Mapping[str, object]:
        """Verify live PostSyncer post state; returns `exists=False` cleanly on 404/deleted."""
        token = self._resolve_token(credentials)
        raw_id = strip_postsyncer_prefix(remote_post_id)
        ps_id = make_postsyncer_post_id(raw_id)

        resp = await self._request(
            "GET",
            f"/posts/{raw_id}",
            token=token,
            allow_404=True,
            redactions=[token],
        )
        if resp.status_code == 404:
            return {
                "exists": False,
                "state": "not_found",
                "remote_post_id": ps_id,
                "platform": platform.value,
            }

        post = _unwrap_data(self._parse_json(resp, redactions=[token]))
        raw_status = str(post.get("status", "unknown")).strip().lower()
        absent = raw_status in _ABSENT_STATUSES
        return {
            "exists": not absent,
            "state": "deleted" if absent else raw_status,
            "remote_post_id": ps_id,
            "remote_url": self._extract_post_url(post, platform),
            "platform": platform.value,
        }

    async def delete_remote(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> RemoteDeleteReceipt:
        """Cancel/delete a PostSyncer post and verify absence; fails loud with DeleteFailedError."""
        if platform == Platform.YOUTUBE:
            self._enforce_youtube_safety(
                external_account_id=str(credentials.get("channel_id", "")),
                extra={},
                credentials=credentials,
            )

        token = self._resolve_token(credentials)
        raw_id = strip_postsyncer_prefix(remote_post_id)
        ps_id = make_postsyncer_post_id(raw_id)

        try:
            resp = await self._request(
                "DELETE",
                f"/posts/{raw_id}",
                token=token,
                allow_404=True,
                redactions=[token],
            )
        except PluginError as exc:
            raise DeleteFailedError(
                f"PostSyncer delete failed for {ps_id} ({platform.value}): {exc}"
            ) from exc

        if resp.status_code >= 400 and resp.status_code != 404:
            raise DeleteFailedError(
                f"PostSyncer delete failed for {ps_id} (HTTP {resp.status_code})"
            )

        # Verify absence after DELETE so a silent server-side no-op NEVER masquerades as recalled.
        try:
            status = await self.get_delivery_status(
                platform=platform,
                remote_post_id=ps_id,
                credentials=credentials,
            )
        except PluginError as exc:
            raise DeleteFailedError(
                f"PostSyncer post-delete verification failed for {ps_id}: {exc}"
            ) from exc

        if bool(status.get("exists", True)):
            raise DeleteFailedError(
                f"PostSyncer post {ps_id} still reported active after delete "
                f"(state={status.get('state')!r})"
            )

        return RemoteDeleteReceipt(
            deleted=True,
            platform=platform,
            remote_post_id=ps_id,
            detail="Deleted and verified absent on PostSyncer",
        )

    # ------------------------------------------------------------------
    # Analytics Helpers (Post + Account Analytics)
    # ------------------------------------------------------------------

    async def get_post_analytics(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
        captured_at: datetime | None = None,
    ) -> AnalyticsSnapshotSpec:
        """Fetch per-post analytics from PostSyncer and normalize to AnalyticsSnapshotSpec."""
        token = self._resolve_token(credentials)
        raw_id = strip_postsyncer_prefix(remote_post_id)
        ps_id = make_postsyncer_post_id(raw_id)

        resp = await self._request(
            "GET",
            f"/analytics/posts/{raw_id}",
            token=token,
            redactions=[token],
        )
        data = _unwrap_data(self._parse_json(resp, redactions=[token]))
        raw_total = data.get("total")
        totals: dict[str, Any] = raw_total if isinstance(raw_total, dict) else data
        views = _safe_int(totals.get("views", totals.get("impressions", 0)))
        likes = _safe_int(totals.get("likes", 0))
        comments = _safe_int(totals.get("comments", 0))
        shares = _safe_int(totals.get("shares", 0))
        watch_time_sec = _safe_decimal(totals.get("watch_time_sec", 0))
        revenue_usd = _safe_decimal(totals.get("estimated_revenue_usd", 0))

        return AnalyticsSnapshotSpec(
            platform=platform,
            remote_post_id=ps_id,
            captured_at=captured_at or datetime.now(UTC),
            views=views,
            likes=likes,
            comments=comments,
            shares=shares,
            watch_time_sec=watch_time_sec,
            estimated_revenue_usd=revenue_usd,
        )

    async def get_account_analytics(
        self,
        *,
        platform: Platform,
        external_account_id: str,
        credentials: Mapping[str, object],
    ) -> dict[str, object]:
        """Fetch account-level PostSyncer analytics summary and platform post index."""
        cleaned_account = external_account_id.strip()
        if not cleaned_account:
            raise ValueError("external_account_id must not be empty")
        token = self._resolve_token(credentials)
        resp = await self._request(
            "GET",
            f"/analytics/accounts/{cleaned_account}",
            token=token,
            redactions=[token],
        )
        data = _unwrap_data(self._parse_json(resp, redactions=[token]))
        raw_posts = data.get("platform_posts")
        posts = (
            [item for item in raw_posts if isinstance(item, dict)]
            if isinstance(raw_posts, list)
            else []
        )
        total_views = sum(_safe_int(p.get("views", p.get("impressions", 0))) for p in posts)
        total_likes = sum(_safe_int(p.get("likes", 0)) for p in posts)
        total_comments = sum(_safe_int(p.get("comments", 0)) for p in posts)
        total_shares = sum(_safe_int(p.get("shares", 0)) for p in posts)
        return {
            "account_id": cleaned_account,
            "platform": platform.value,
            "post_count": len(posts),
            "platform_posts": posts,
            "totals": {
                "views": total_views,
                "likes": total_likes,
                "comments": total_comments,
                "shares": total_shares,
            },
        }

    # ------------------------------------------------------------------
    # Internal Helpers
    # ------------------------------------------------------------------

    def _resolve_token(self, credentials: Mapping[str, object]) -> str:
        for key in ("api_token", "postsyncer_token", "access_token", "token", "raw_token"):
            raw = credentials.get(key)
            if isinstance(raw, str) and raw.strip():
                return raw.strip()
        if self._default_token:
            return self._default_token
        raise PluginError("Missing PostSyncer API token in credentials or environment")

    def _resolve_workspace_id(
        self,
        credentials: Mapping[str, object],
        extra: Mapping[str, object],
    ) -> int:
        for candidate in (
            extra.get("workspace_id"),
            credentials.get("workspace_id"),
            self._default_workspace_id,
        ):
            if candidate is not None and not isinstance(candidate, bool):
                try:
                    ws_id = int(str(candidate))
                except ValueError as exc:
                    raise PluginError(f"Invalid PostSyncer workspace_id: {candidate!r}") from exc
                if ws_id > 0:
                    return ws_id
        raise PluginError("PostSyncer workspace_id is required in credentials or request.extra")

    def _enforce_youtube_safety(
        self,
        *,
        external_account_id: str,
        extra: Mapping[str, object],
        credentials: Mapping[str, object],
    ) -> None:
        title = str(
            extra.get("channel_title")
            or extra.get("display_name")
            or credentials.get("channel_title")
            or credentials.get("display_name")
            or ""
        )
        handle = str(extra.get("handle") or credentials.get("handle") or "")
        channel_id = str(
            extra.get("youtube_channel_id")
            or credentials.get("youtube_channel_id")
            or credentials.get("channel_id")
            or external_account_id
            or ""
        )
        expected_raw = extra.get("expected_youtube_channel_id") or credentials.get(
            "expected_youtube_channel_id"
        )
        expected = str(expected_raw).strip() if expected_raw else None

        extra_blocked = list(self._blocked_yt_ids)
        for source in (extra, credentials):
            raw_blocked = source.get("blocked_youtube_channel_ids")
            if isinstance(raw_blocked, (list, tuple, set, frozenset)):
                extra_blocked.extend(str(item).strip() for item in raw_blocked if str(item).strip())

        assert_safe_youtube_target(
            title,
            channel_id,
            handle=handle,
            expected_channel_id=expected,
            extra_blocked_titles=self._extra_blocked_yt_titles,
            blocked_channel_ids=extra_blocked,
        )

    async def _resolve_media_ids(
        self,
        *,
        request: PublishRequest,
        workspace_id: int,
        credentials: Mapping[str, object],
        transit_urls: Mapping[str, str] | None,
    ) -> list[int]:
        media_ids: list[int] = []
        raw_ids = request.extra.get("media_ids")
        if isinstance(raw_ids, (list, tuple)):
            for item in raw_ids:
                if isinstance(item, bool):
                    raise ValueError("media_ids entries must be integers")
                media_ids.append(int(str(item)))

        if transit_urls:
            for r2_key, signed_url in transit_urls.items():
                filename = r2_key.rsplit("/", 1)[-1] or "media.mp4"
                mid = await self.upload_media(
                    workspace_id=workspace_id,
                    credentials=credentials,
                    media_url=signed_url,
                    filename=filename,
                )
                media_ids.append(mid)

        raw_bytes = request.extra.get("media_bytes")
        if isinstance(raw_bytes, bytes) and raw_bytes:
            filename = str(request.extra.get("media_filename") or "media.mp4")
            content_type = str(request.extra.get("media_content_type") or "video/mp4")
            mid = await self.upload_media(
                workspace_id=workspace_id,
                credentials=credentials,
                media_bytes=raw_bytes,
                filename=filename,
                content_type=content_type,
            )
            media_ids.append(mid)

        return media_ids

    def _extract_post_url(self, post: Mapping[str, Any], platform: Platform) -> str | None:
        direct_url = post.get("post_url") or post.get("url")
        if isinstance(direct_url, str) and direct_url.strip():
            return direct_url.strip()
        platforms = post.get("platforms")
        if isinstance(platforms, list):
            for entry in platforms:
                if not isinstance(entry, dict):
                    continue
                if str(entry.get("platform", "")).lower() == platform.value:
                    url = entry.get("post_url") or entry.get("url")
                    if isinstance(url, str) and url.strip():
                        return url.strip()
            for entry in platforms:
                if isinstance(entry, dict):
                    url = entry.get("post_url") or entry.get("url")
                    if isinstance(url, str) and url.strip():
                        return url.strip()
        return None

    async def _request(
        self,
        method: str,
        path: str,
        *,
        token: str,
        json_body: dict[str, Any] | None = None,
        data: dict[str, str] | None = None,
        files: dict[str, tuple[str, bytes, str]] | None = None,
        extra_headers: Mapping[str, str] | None = None,
        allow_404: bool = False,
        redactions: Iterable[str] = (),
    ) -> httpx.Response:
        headers: dict[str, str] = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "User-Agent": f"lumen-social-{PLUGIN_ID}/{PLUGIN_VERSION}",
        }
        if extra_headers:
            headers.update(extra_headers)
        url = f"{self._base_url}{path}"

        try:
            async with httpx.AsyncClient(
                transport=self._transport,
                timeout=self._timeout,
            ) as client:
                response = await client.request(
                    method,
                    url,
                    headers=headers,
                    json=json_body,
                    data=data,
                    files=files,
                )
        except httpx.HTTPError as exc:
            safe_msg = _scrub_sensitive_text(str(exc), redactions=redactions)
            raise PluginError(
                f"PostSyncer transport error on {method} {path}: {exc.__class__.__name__}: "
                f"{safe_msg}"
            ) from None

        if response.status_code == 404 and allow_404:
            return response
        if response.status_code >= 400:
            snippet = _scrub_sensitive_text(response.text[:300], redactions=redactions)
            raise PluginError(
                f"PostSyncer HTTP {response.status_code} on {method} {path}: {snippet}"
            )
        return response

    def _parse_json(
        self,
        response: httpx.Response,
        *,
        redactions: Iterable[str] = (),
    ) -> object:
        try:
            return response.json()
        except ValueError:
            snippet = _scrub_sensitive_text(response.text[:200], redactions=redactions)
            raise PluginError(f"PostSyncer returned non-JSON body: {snippet}") from None
