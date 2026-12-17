"""Direct YouTube Data API v3 publisher plugin with personal-account hard-blocking."""

from __future__ import annotations

import asyncio
import mimetypes
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

import httpx

from lumen_social.domain.publishing import (
    assert_post_type_matches_platform,
    assert_safe_youtube_target,
    validate_delivery_copy,
)
from lumen_social.domain.types import (
    DeleteFailedError,
    DeliveryState,
    Platform,
    PostType,
    PublisherBackend,
    require_strict_bool,
)
from lumen_social.sdk.manifest import PluginKind, PluginManifest
from lumen_social.sdk.protocols import PublishReceipt, PublishRequest, RemoteDeleteReceipt

from .oauth import (
    YOUTUBE_CHANNELS_URL,
    DirectPublisherError,
    TokenRefreshCallback,
    assert_comment_reply_approved,
    collect_credential_secrets,
    refresh_google_token,
    resolve_access_token,
    sanitize_error_text,
    unwrap_secret_str,
)

PLUGIN_ID = "direct-youtube"
PLUGIN_VERSION = "0.1.0"

YOUTUBE_UPLOAD_URL = "https://www.googleapis.com/upload/youtube/v3/videos"
YOUTUBE_THUMB_UPLOAD_URL = "https://www.googleapis.com/upload/youtube/v3/thumbnails/set"
YOUTUBE_VIDEOS_URL = "https://www.googleapis.com/youtube/v3/videos"
YOUTUBE_COMMENTS_URL = "https://www.googleapis.com/youtube/v3/comments"

CHUNK_SIZE_BYTES = 8 * 1024 * 1024  # 8 MiB (multiple of 256 KiB)

type MediaResolver = Callable[
    [PublishRequest, Mapping[str, str] | None],
    Awaitable[tuple[bytes, str]],
]


def _raise_for_youtube_error(
    resp: httpx.Response,
    *,
    action: str,
    extra_redactions: Iterable[str] = (),
) -> None:
    if resp.status_code < 400:
        return
    body = sanitize_error_text(resp.text, extra_redactions=extra_redactions)[:600]
    quota = resp.status_code in {403, 429} and (
        "quotaExceeded" in body or "uploadLimitExceeded" in body or "rateLimitExceeded" in body
    )
    retryable = quota or resp.status_code >= 500
    raise DirectPublisherError(
        f"YouTube {action} failed (HTTP {resp.status_code}): {body}",
        platform=Platform.YOUTUBE,
        status_code=resp.status_code,
        retryable=retryable,
        quota_exceeded=quota,
    )


def _extract_str_iterable(raw: object) -> tuple[str, ...]:
    if isinstance(raw, (list, tuple, set, frozenset)):
        return tuple(str(item).strip() for item in raw if str(item).strip())
    return ()


def _file_uri_to_path(uri: str) -> Path | None:
    parsed = urlsplit(uri)
    if parsed.scheme == "file":
        raw_path = unquote(parsed.path)
        if len(raw_path) >= 3 and raw_path[0] == "/" and raw_path[2] == ":":
            raw_path = raw_path[1:]
        return Path(raw_path)
    return None


def _format_publish_at(scheduled_for: datetime) -> str:
    return scheduled_for.astimezone(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


class DirectYouTubePublisher:
    """Direct YouTube Data API v3 PublisherPlugin enforcing personal-account & copy guardrails."""

    def __init__(
        self,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout_seconds: float = 120.0,
        refresh_callback: TokenRefreshCallback | None = None,
        media_resolver: MediaResolver | None = None,
        blocked_channel_ids: Iterable[str] = (),
        extra_blocked_titles: Iterable[str] = (),
        verify_remote_identity: bool = True,
    ) -> None:
        self._transport = transport
        self._timeout = httpx.Timeout(timeout_seconds)
        self._refresh_callback = refresh_callback
        self._media_resolver = media_resolver
        self._blocked_channel_ids = frozenset(
            item.strip() for item in blocked_channel_ids if item.strip()
        )
        self._extra_blocked_titles = tuple(
            item.strip() for item in extra_blocked_titles if item.strip()
        )
        self._verify_remote_identity = require_strict_bool(
            verify_remote_identity,
            field="verify_remote_identity",
        )
        self._manifest = PluginManifest(
            plugin_id=PLUGIN_ID,
            kind=PluginKind.PUBLISHER,
            version=PLUGIN_VERSION,
            display_name="Direct YouTube Publisher",
            description=(
                "Direct YouTube Data API v3 resumable uploader, scheduler, editor, "
                "deleter, and human-gated comment replier."
            ),
            supported_platforms=(Platform.YOUTUBE,),
            required_capabilities=["oauth:google", "youtube:upload", "youtube:manage"],
        )

    @property
    def manifest(self) -> PluginManifest:
        return self._manifest

    def backend(self) -> PublisherBackend:
        return PublisherBackend.DIRECT

    def supported_platforms(self) -> frozenset[Platform]:
        return frozenset({Platform.YOUTUBE})

    async def publish_or_schedule(
        self,
        request: PublishRequest,
        *,
        credentials: Mapping[str, object],
        transit_urls: Mapping[str, str] | None = None,
    ) -> PublishReceipt:
        """Upload and optionally schedule a YouTube Short or Video via resumable upload."""
        if request.platform != Platform.YOUTUBE:
            raise ValueError(
                f"DirectYouTubePublisher only supports YouTube, got {request.platform.value!r}"
            )
        assert_post_type_matches_platform(request.platform, request.post_type)
        validate_delivery_copy(
            Platform.YOUTUBE,
            title=request.title,
            text=request.text,
            tags=request.tags,
        )
        ai_disclosure = require_strict_bool(request.ai_disclosure, field="ai_disclosure")
        made_for_kids = require_strict_bool(request.made_for_kids, field="made_for_kids")
        draft_mode = require_strict_bool(request.draft_mode, field="draft_mode")
        paid_placement = require_strict_bool(
            request.extra.get("paid_product_placement", False),
            field="paid_product_placement",
        )

        self._check_local_target_safety(
            credentials=credentials,
            expected_channel_id=request.external_account_id,
            extra=request.extra,
        )

        transit_secrets = tuple(transit_urls.values()) if transit_urls else ()
        cred_secrets = collect_credential_secrets(credentials)
        access_token = await self._resolve_token(credentials)
        redactions = (*cred_secrets, *transit_secrets, access_token)

        async with httpx.AsyncClient(
            transport=self._transport,
            timeout=self._timeout,
        ) as client:
            if self._verify_remote_identity:
                await self._verify_remote_channel_identity(
                    client,
                    access_token=access_token,
                    expected_channel_id=request.external_account_id,
                    credentials=credentials,
                    redactions=redactions,
                )

            video_bytes, upload_mime = await self._resolve_video_payload(
                client,
                request=request,
                transit_urls=transit_urls,
                redactions=redactions,
            )

            publish_at = (
                _format_publish_at(request.scheduled_for)
                if request.scheduled_for is not None and not draft_mode
                else None
            )
            if draft_mode or publish_at is not None:
                effective_privacy = "private"
            else:
                effective_privacy = str(request.extra.get("privacy_status") or "public").strip()

            snippet: dict[str, Any] = {
                "title": request.title,
                "description": request.text,
                "categoryId": str(request.extra.get("category_id") or "28"),
            }
            if request.tags:
                snippet["tags"] = list(request.tags)
            default_language = request.extra.get("default_language")
            if isinstance(default_language, str) and default_language.strip():
                snippet["defaultLanguage"] = default_language.strip()

            status: dict[str, Any] = {
                "privacyStatus": effective_privacy,
                "selfDeclaredMadeForKids": made_for_kids,
                "containsSyntheticMedia": ai_disclosure,
                "hasPaidProductPlacement": paid_placement,
            }
            if publish_at is not None:
                status["publishAt"] = publish_at

            metadata = {"snippet": snippet, "status": status}
            try:
                init_resp = await client.post(
                    YOUTUBE_UPLOAD_URL,
                    params={"uploadType": "resumable", "part": "snippet,status"},
                    headers={
                        "Authorization": f"Bearer {access_token}",
                        "X-Upload-Content-Length": str(len(video_bytes)),
                        "X-Upload-Content-Type": upload_mime,
                    },
                    json=metadata,
                )
                _raise_for_youtube_error(
                    init_resp,
                    action="upload_init",
                    extra_redactions=redactions,
                )
                session_uri = init_resp.headers.get("Location") or init_resp.headers.get("location")
                if not session_uri:
                    raise DirectPublisherError(
                        "YouTube resumable init missing Location header.",
                        platform=Platform.YOUTUBE,
                    )
                upload_redactions = (*redactions, session_uri)

                if len(video_bytes) <= CHUNK_SIZE_BYTES:
                    put_resp = await client.put(
                        session_uri,
                        headers={
                            "Content-Type": upload_mime,
                            "Content-Length": str(len(video_bytes)),
                        },
                        content=video_bytes,
                    )
                    _raise_for_youtube_error(
                        put_resp,
                        action="upload_put",
                        extra_redactions=upload_redactions,
                    )
                    result = put_resp.json()
                else:
                    result = await self._upload_chunked(
                        client,
                        session_uri=session_uri,
                        raw_bytes=video_bytes,
                        upload_mime=upload_mime,
                        redactions=upload_redactions,
                    )
            except httpx.HTTPError as exc:
                detail = sanitize_error_text(str(exc), extra_redactions=redactions)
                raise DirectPublisherError(
                    f"YouTube upload transport error: {detail}",
                    platform=Platform.YOUTUBE,
                    retryable=True,
                ) from None

            video_id = str(result.get("id") or "").strip()
            if not video_id:
                raise DirectPublisherError(
                    "YouTube upload response omitted video id.",
                    platform=Platform.YOUTUBE,
                )

            await self._maybe_upload_thumbnail(
                client,
                access_token=access_token,
                video_id=video_id,
                extra=request.extra,
                redactions=redactions,
            )

        if draft_mode:
            delivery_state = DeliveryState.STAGED
        elif publish_at is not None:
            delivery_state = DeliveryState.SCHEDULED
        else:
            delivery_state = DeliveryState.PUBLISHED

        remote_url = (
            f"https://www.youtube.com/shorts/{video_id}"
            if request.post_type == PostType.YOUTUBE_SHORT
            else f"https://www.youtube.com/watch?v={video_id}"
        )
        return PublishReceipt(
            state=delivery_state,
            remote_post_id=video_id,
            remote_url=remote_url,
            scheduled_for=request.scheduled_for
            if delivery_state == DeliveryState.SCHEDULED
            else None,
            published_at=datetime.now(UTC) if delivery_state == DeliveryState.PUBLISHED else None,
            ai_disclosure_sent=ai_disclosure,
            raw={
                "video_id": video_id,
                "privacy_status": effective_privacy,
                "publish_at": publish_at,
            },
        )

    async def delete_remote(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> RemoteDeleteReceipt:
        """Delete a YouTube video remotely; raises DeleteFailedError on any failure."""
        if platform != Platform.YOUTUBE:
            raise ValueError(
                f"DirectYouTubePublisher only supports YouTube, got {platform.value!r}"
            )
        video_id = remote_post_id.strip()
        if not video_id:
            raise ValueError("remote_post_id must not be empty")

        self._check_local_target_safety(credentials=credentials)
        cred_secrets = collect_credential_secrets(credentials)
        access_token = await self._resolve_token(credentials)
        redactions = (*cred_secrets, access_token)

        async with httpx.AsyncClient(
            transport=self._transport,
            timeout=self._timeout,
        ) as client:
            if self._verify_remote_identity:
                await self._verify_remote_channel_identity(
                    client,
                    access_token=access_token,
                    expected_channel_id=unwrap_secret_str(credentials.get("expected_channel_id"))
                    or None,
                    credentials=credentials,
                    redactions=redactions,
                )
            try:
                resp = await client.delete(
                    YOUTUBE_VIDEOS_URL,
                    params={"id": video_id},
                    headers={"Authorization": f"Bearer {access_token}"},
                )
            except httpx.HTTPError as exc:
                detail = sanitize_error_text(str(exc), extra_redactions=redactions)
                raise DeleteFailedError(
                    f"YouTube delete transport error for {video_id!r}: {detail}"
                ) from None

            if resp.status_code >= 400:
                detail = sanitize_error_text(resp.text, extra_redactions=redactions)[:300]
                raise DeleteFailedError(
                    f"YouTube delete failed for {video_id!r} (HTTP {resp.status_code}): {detail}"
                )

        return RemoteDeleteReceipt(
            deleted=True,
            platform=Platform.YOUTUBE,
            remote_post_id=video_id,
            detail="deleted",
        )

    async def get_delivery_status(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> Mapping[str, object]:
        """Inspect remote YouTube video state (`exists=False` when deleted or missing)."""
        if platform != Platform.YOUTUBE:
            raise ValueError(
                f"DirectYouTubePublisher only supports YouTube, got {platform.value!r}"
            )
        video_id = remote_post_id.strip()
        if not video_id:
            raise ValueError("remote_post_id must not be empty")

        cred_secrets = collect_credential_secrets(credentials)
        access_token = await self._resolve_token(credentials)
        redactions = (*cred_secrets, access_token)

        try:
            async with httpx.AsyncClient(
                transport=self._transport,
                timeout=self._timeout,
            ) as client:
                resp = await client.get(
                    YOUTUBE_VIDEOS_URL,
                    params={"id": video_id, "part": "snippet,status,processingDetails,statistics"},
                    headers={"Authorization": f"Bearer {access_token}"},
                )
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"YouTube videos.list transport error: {detail}",
                platform=Platform.YOUTUBE,
                retryable=True,
            ) from None

        if resp.status_code == 404:
            return {
                "exists": False,
                "state": "not_found",
                "platform": Platform.YOUTUBE.value,
                "remote_post_id": video_id,
            }
        _raise_for_youtube_error(resp, action="videos.list", extra_redactions=redactions)
        items = resp.json().get("items") or []
        if not items:
            return {
                "exists": False,
                "state": "not_found",
                "platform": Platform.YOUTUBE.value,
                "remote_post_id": video_id,
            }

        item = items[0]
        status_obj = item.get("status") or {}
        proc_obj = item.get("processingDetails") or {}
        privacy = str(status_obj.get("privacyStatus") or "")
        publish_at = status_obj.get("publishAt")
        if privacy == "private" and publish_at:
            state = DeliveryState.SCHEDULED.value
        elif privacy == "public":
            state = DeliveryState.PUBLISHED.value
        else:
            state = DeliveryState.STAGED.value

        return {
            "exists": True,
            "state": state,
            "platform": Platform.YOUTUBE.value,
            "remote_post_id": video_id,
            "privacy_status": privacy,
            "publish_at": publish_at,
            "processing_status": proc_obj.get("processingStatus"),
            "url": f"https://www.youtube.com/watch?v={video_id}",
        }

    async def update_video(
        self,
        *,
        video_id: str,
        credentials: Mapping[str, object],
        title: str | None = None,
        description: str | None = None,
        tags: Sequence[str] | None = None,
        category_id: str | None = None,
        privacy_status: str | None = None,
        publish_at: datetime | None = None,
        ai_disclosure: bool | None = None,
    ) -> dict[str, object]:
        """Update YouTube video metadata while enforcing personal-account and copy guardrails."""
        cleaned_id = video_id.strip()
        if not cleaned_id:
            raise ValueError("video_id must not be empty")
        if ai_disclosure is not None:
            ai_disclosure = require_strict_bool(ai_disclosure, field="ai_disclosure")

        self._check_local_target_safety(credentials=credentials)
        cred_secrets = collect_credential_secrets(credentials)
        access_token = await self._resolve_token(credentials)
        redactions = (*cred_secrets, access_token)

        async with httpx.AsyncClient(
            transport=self._transport,
            timeout=self._timeout,
        ) as client:
            if self._verify_remote_identity:
                await self._verify_remote_channel_identity(
                    client,
                    access_token=access_token,
                    expected_channel_id=unwrap_secret_str(credentials.get("expected_channel_id"))
                    or None,
                    credentials=credentials,
                    redactions=redactions,
                )

            try:
                get_resp = await client.get(
                    YOUTUBE_VIDEOS_URL,
                    params={"id": cleaned_id, "part": "snippet,status"},
                    headers={"Authorization": f"Bearer {access_token}"},
                )
                _raise_for_youtube_error(
                    get_resp, action="videos.list", extra_redactions=redactions
                )
                items = get_resp.json().get("items") or []
                if not items:
                    raise DirectPublisherError(
                        f"YouTube video {cleaned_id!r} not found.",
                        platform=Platform.YOUTUBE,
                        status_code=404,
                    )
                current = items[0]
                snippet = dict(current.get("snippet") or {})
                status = dict(current.get("status") or {})

                if title is not None:
                    snippet["title"] = title
                if description is not None:
                    snippet["description"] = description
                if tags is not None:
                    snippet["tags"] = list(tags)
                if category_id is not None:
                    snippet["categoryId"] = category_id

                validate_delivery_copy(
                    Platform.YOUTUBE,
                    title=str(snippet.get("title") or ""),
                    text=str(snippet.get("description") or ""),
                    tags=tuple(str(t) for t in (snippet.get("tags") or ())),
                )

                if publish_at is not None:
                    status["publishAt"] = _format_publish_at(publish_at)
                    status["privacyStatus"] = "private"
                elif privacy_status is not None:
                    status["privacyStatus"] = privacy_status
                if ai_disclosure is not None:
                    status["containsSyntheticMedia"] = ai_disclosure

                body = {
                    "id": cleaned_id,
                    "snippet": {
                        key: snippet[key]
                        for key in (
                            "title",
                            "description",
                            "tags",
                            "categoryId",
                            "defaultLanguage",
                        )
                        if key in snippet
                    },
                    "status": {
                        key: status[key]
                        for key in (
                            "privacyStatus",
                            "publishAt",
                            "selfDeclaredMadeForKids",
                            "containsSyntheticMedia",
                            "hasPaidProductPlacement",
                        )
                        if key in status
                    },
                }
                put_resp = await client.put(
                    YOUTUBE_VIDEOS_URL,
                    params={"part": "snippet,status"},
                    headers={"Authorization": f"Bearer {access_token}"},
                    json=body,
                )
                _raise_for_youtube_error(
                    put_resp, action="videos.update", extra_redactions=redactions
                )
                updated = put_resp.json()
            except httpx.HTTPError as exc:
                detail = sanitize_error_text(str(exc), extra_redactions=redactions)
                raise DirectPublisherError(
                    f"YouTube videos.update transport error: {detail}",
                    platform=Platform.YOUTUBE,
                    retryable=True,
                ) from None

        return {"id": str(updated.get("id") or cleaned_id), "status": updated.get("status", {})}

    async def reply_to_comment(
        self,
        *,
        parent_comment_id: str,
        text: str,
        credentials: Mapping[str, object],
        human_approved: bool = False,
        approved_by_actor: str | None = None,
    ) -> dict[str, object]:
        """Post a YouTube comment reply strictly gated on human approval & safe target."""
        cleaned_reply = assert_comment_reply_approved(
            human_approved=human_approved,
            approved_by_actor=approved_by_actor,
            platform=Platform.YOUTUBE,
            reply_text=text,
        )
        parent_id = parent_comment_id.strip()
        if not parent_id:
            raise ValueError("parent_comment_id must not be empty")

        self._check_local_target_safety(credentials=credentials)
        cred_secrets = collect_credential_secrets(credentials)
        access_token = await self._resolve_token(credentials)
        redactions = (*cred_secrets, access_token)

        async with httpx.AsyncClient(
            transport=self._transport,
            timeout=self._timeout,
        ) as client:
            if self._verify_remote_identity:
                await self._verify_remote_channel_identity(
                    client,
                    access_token=access_token,
                    expected_channel_id=unwrap_secret_str(credentials.get("expected_channel_id"))
                    or None,
                    credentials=credentials,
                    redactions=redactions,
                )
            try:
                resp = await client.post(
                    YOUTUBE_COMMENTS_URL,
                    params={"part": "snippet"},
                    headers={"Authorization": f"Bearer {access_token}"},
                    json={"snippet": {"parentId": parent_id, "textOriginal": cleaned_reply}},
                )
                _raise_for_youtube_error(
                    resp, action="comments.insert", extra_redactions=redactions
                )
                payload = resp.json()
            except httpx.HTTPError as exc:
                detail = sanitize_error_text(str(exc), extra_redactions=redactions)
                raise DirectPublisherError(
                    f"YouTube comments.insert transport error: {detail}",
                    platform=Platform.YOUTUBE,
                    retryable=True,
                ) from None

        return {
            "id": str(payload.get("id") or ""),
            "parent_comment_id": parent_id,
            "platform": Platform.YOUTUBE.value,
        }

    # ------------------------------------------------------------------
    # Internal Helpers
    # ------------------------------------------------------------------

    async def _resolve_token(self, credentials: Mapping[str, object]) -> str:
        callback = self._refresh_callback
        if callback is None:
            client_id = unwrap_secret_str(credentials.get("client_id"))
            client_secret = unwrap_secret_str(credentials.get("client_secret"))
            refresh_tok = unwrap_secret_str(credentials.get("refresh_token"))
            if client_id and client_secret and refresh_tok:

                async def _auto_refresh(
                    _platform: Platform,
                    _creds: Mapping[str, object],
                ) -> str:
                    bundle = await refresh_google_token(
                        client_id=client_id,
                        client_secret=client_secret,
                        refresh_token=refresh_tok,
                        transport=self._transport,
                    )
                    return bundle.access_token.get_secret_value()

                callback = _auto_refresh

        return await resolve_access_token(
            Platform.YOUTUBE,
            credentials,
            preferred_keys=("access_token",),
            refresh_callback=callback,
        )

    def _check_local_target_safety(
        self,
        *,
        credentials: Mapping[str, object],
        expected_channel_id: str | None = None,
        extra: Mapping[str, object] | None = None,
    ) -> None:
        extra_map = extra or {}
        channel_title = str(
            credentials.get("channel_title")
            or credentials.get("display_name")
            or extra_map.get("channel_title")
            or ""
        )
        channel_id = str(
            credentials.get("channel_id")
            or credentials.get("external_account_id")
            or expected_channel_id
            or ""
        )
        handle = str(credentials.get("handle") or extra_map.get("handle") or "")
        expected = (
            expected_channel_id or unwrap_secret_str(credentials.get("expected_channel_id")) or None
        )
        blocked_ids = (
            *self._blocked_channel_ids,
            *_extract_str_iterable(credentials.get("blocked_channel_ids")),
        )
        extra_titles = (
            *self._extra_blocked_titles,
            *_extract_str_iterable(credentials.get("extra_blocked_titles")),
        )
        assert_safe_youtube_target(
            channel_title,
            channel_id,
            handle=handle,
            expected_channel_id=expected,
            extra_blocked_titles=extra_titles,
            blocked_channel_ids=blocked_ids,
        )

    async def _verify_remote_channel_identity(
        self,
        client: httpx.AsyncClient,
        *,
        access_token: str,
        expected_channel_id: str | None,
        credentials: Mapping[str, object],
        redactions: Iterable[str],
    ) -> None:
        try:
            resp = await client.get(
                YOUTUBE_CHANNELS_URL,
                params={"part": "snippet", "mine": "true"},
                headers={"Authorization": f"Bearer {access_token}"},
            )
            _raise_for_youtube_error(resp, action="channels.verify", extra_redactions=redactions)
            items = resp.json().get("items") or []
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"YouTube channel verification transport error: {detail}",
                platform=Platform.YOUTUBE,
                retryable=True,
            ) from None

        if not items:
            raise DirectPublisherError(
                "YouTube OAuth token resolved to zero channels; refusing operation.",
                platform=Platform.YOUTUBE,
            )
        channel_obj = items[0]
        live_id = str(channel_obj.get("id") or "").strip()
        snippet = channel_obj.get("snippet") or {}
        live_title = str(snippet.get("title") or "").strip()
        live_handle = str(snippet.get("customUrl") or "").strip()
        blocked_ids = (
            *self._blocked_channel_ids,
            *_extract_str_iterable(credentials.get("blocked_channel_ids")),
        )
        extra_titles = (
            *self._extra_blocked_titles,
            *_extract_str_iterable(credentials.get("extra_blocked_titles")),
        )
        assert_safe_youtube_target(
            live_title,
            live_id,
            handle=live_handle,
            expected_channel_id=expected_channel_id,
            extra_blocked_titles=extra_titles,
            blocked_channel_ids=blocked_ids,
        )

    async def _resolve_video_payload(
        self,
        client: httpx.AsyncClient,
        *,
        request: PublishRequest,
        transit_urls: Mapping[str, str] | None,
        redactions: Iterable[str],
    ) -> tuple[bytes, str]:
        if self._media_resolver is not None:
            return await self._media_resolver(request, transit_urls)

        raw_bytes = request.extra.get("video_bytes")
        if isinstance(raw_bytes, bytes):
            mime = str(request.extra.get("mime_type") or "video/mp4")
            return raw_bytes, mime

        raw_path = request.extra.get("video_path")
        if isinstance(raw_path, (str, Path)) and str(raw_path).strip():
            path = Path(raw_path)
            if not await asyncio.to_thread(path.is_file):
                raise FileNotFoundError(f"YouTube video file not found: {path.name}")
            guessed, _ = mimetypes.guess_type(path.name)
            return await asyncio.to_thread(path.read_bytes), guessed or "video/mp4"

        if transit_urls:
            ordered_keys = [k for k in request.r2_keys if k in transit_urls] or list(
                transit_urls.keys()
            )
            chosen_key = ordered_keys[0]
            presigned = transit_urls[chosen_key]
            try:
                dl_resp = await client.get(presigned)
                if dl_resp.status_code >= 400:
                    raise DirectPublisherError(
                        f"Failed fetching staged video for YouTube upload "
                        f"(HTTP {dl_resp.status_code}).",
                        platform=Platform.YOUTUBE,
                        status_code=dl_resp.status_code,
                        retryable=dl_resp.status_code >= 500,
                    )
                guessed, _ = mimetypes.guess_type(chosen_key)
                content_type = dl_resp.headers.get("content-type") or guessed or "video/mp4"
                return dl_resp.content, content_type
            except httpx.HTTPError as exc:
                detail = sanitize_error_text(str(exc), extra_redactions=(*redactions, presigned))
                raise DirectPublisherError(
                    f"Transport error fetching staged video for YouTube: {detail}",
                    platform=Platform.YOUTUBE,
                    retryable=True,
                ) from None

        for uri in request.media_uris:
            file_path = _file_uri_to_path(uri)
            if file_path is not None and await asyncio.to_thread(file_path.is_file):
                guessed, _ = mimetypes.guess_type(file_path.name)
                return await asyncio.to_thread(file_path.read_bytes), guessed or "video/mp4"

        raise DirectPublisherError(
            "No video payload supplied for YouTube upload "
            "(provide video_bytes, video_path, transit_urls, or media_resolver).",
            platform=Platform.YOUTUBE,
        )

    async def _upload_chunked(
        self,
        client: httpx.AsyncClient,
        *,
        session_uri: str,
        raw_bytes: bytes,
        upload_mime: str,
        redactions: Iterable[str],
    ) -> dict[str, Any]:
        total = len(raw_bytes)
        offset = 0
        while offset < total:
            end = min(offset + CHUNK_SIZE_BYTES, total)
            chunk = raw_bytes[offset:end]
            resp = await client.put(
                session_uri,
                headers={
                    "Content-Type": upload_mime,
                    "Content-Length": str(len(chunk)),
                    "Content-Range": f"bytes {offset}-{end - 1}/{total}",
                },
                content=chunk,
            )
            if resp.status_code == 308:
                offset = end
                continue
            _raise_for_youtube_error(resp, action="upload_chunk", extra_redactions=redactions)
            return dict(resp.json())
        raise DirectPublisherError(
            "YouTube chunked upload completed bytes without final JSON response.",
            platform=Platform.YOUTUBE,
        )

    async def _maybe_upload_thumbnail(
        self,
        client: httpx.AsyncClient,
        *,
        access_token: str,
        video_id: str,
        extra: Mapping[str, object],
        redactions: Iterable[str],
    ) -> None:
        thumb_bytes: bytes | None = None
        thumb_mime = str(extra.get("thumbnail_mime_type") or "image/png")

        raw_thumb = extra.get("thumbnail_bytes")
        if isinstance(raw_thumb, bytes):
            thumb_bytes = raw_thumb
        else:
            raw_path = extra.get("thumbnail_path")
            if isinstance(raw_path, (str, Path)) and str(raw_path).strip():
                path = Path(raw_path)
                if not await asyncio.to_thread(path.is_file):
                    raise FileNotFoundError(f"YouTube thumbnail file not found: {path.name}")
                guessed, _ = mimetypes.guess_type(path.name)
                thumb_mime = guessed or "image/png"
                thumb_bytes = await asyncio.to_thread(path.read_bytes)

        if thumb_bytes is None:
            return

        try:
            resp = await client.post(
                YOUTUBE_THUMB_UPLOAD_URL,
                params={"videoId": video_id, "uploadType": "media"},
                headers={
                    "Authorization": f"Bearer {access_token}",
                    "Content-Type": thumb_mime,
                },
                content=thumb_bytes,
            )
            _raise_for_youtube_error(resp, action="thumbnails.set", extra_redactions=redactions)
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"YouTube thumbnails.set transport error: {detail}",
                platform=Platform.YOUTUBE,
                retryable=True,
            ) from None
