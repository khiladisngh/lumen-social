"""Direct Facebook Pages Graph API publisher plugin."""

from __future__ import annotations

import asyncio
import mimetypes
from collections.abc import Awaitable, Callable, Iterable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import unquote, urlsplit

import httpx

from lumen_social.domain.publishing import (
    assert_post_type_matches_platform,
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
    DEFAULT_META_GRAPH_VERSION,
    DirectPublisherError,
    TokenRefreshCallback,
    assert_comment_reply_approved,
    collect_credential_secrets,
    raise_for_meta_error,
    resolve_access_token,
    sanitize_error_text,
    validate_graph_version,
)

PLUGIN_ID = "direct-facebook"
PLUGIN_VERSION = "0.1.0"

type FacebookMediaResolver = Callable[
    [PublishRequest, Mapping[str, str] | None],
    Awaitable[tuple[bytes, str, str]],
]


def _file_uri_to_path(uri: str) -> Path | None:
    parsed = urlsplit(uri)
    if parsed.scheme == "file":
        raw_path = unquote(parsed.path)
        if len(raw_path) >= 3 and raw_path[0] == "/" and raw_path[2] == ":":
            raw_path = raw_path[1:]
        return Path(raw_path)
    return None


def _is_meta_not_found(resp: httpx.Response) -> bool:
    if resp.status_code == 404:
        return True
    if resp.status_code == 400:
        try:
            err = resp.json().get("error") or {}
        except ValueError:
            return False
        code = err.get("code")
        msg = str(err.get("message") or "").lower()
        if code in {100, 803} and ("does not exist" in msg or "unsupported get request" in msg):
            return True
    return False


class DirectFacebookPublisher:
    """Direct Meta Graph API publisher for Facebook Page Reels, Feed posts, and Stories."""

    def __init__(
        self,
        *,
        graph_version: str = DEFAULT_META_GRAPH_VERSION,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout_seconds: float = 120.0,
        refresh_callback: TokenRefreshCallback | None = None,
        media_resolver: FacebookMediaResolver | None = None,
    ) -> None:
        self._graph_version = validate_graph_version(graph_version)
        self._graph_base = f"https://graph.facebook.com/{self._graph_version}"
        self._transport = transport
        self._timeout = httpx.Timeout(timeout_seconds)
        self._refresh_callback = refresh_callback
        self._media_resolver = media_resolver
        self._manifest = PluginManifest(
            plugin_id=PLUGIN_ID,
            kind=PluginKind.PUBLISHER,
            version=PLUGIN_VERSION,
            display_name="Direct Facebook Publisher",
            description=(
                "Direct Meta Graph API Facebook Page publisher for Reels, Feed posts, "
                "Stories, verified deletes, and human-gated comment replies."
            ),
            supported_platforms=(Platform.FACEBOOK,),
            required_capabilities=["oauth:meta", "facebook:pages_manage_posts"],
        )

    @property
    def manifest(self) -> PluginManifest:
        return self._manifest

    def backend(self) -> PublisherBackend:
        return PublisherBackend.DIRECT

    def supported_platforms(self) -> frozenset[Platform]:
        return frozenset({Platform.FACEBOOK})

    async def publish_or_schedule(
        self,
        request: PublishRequest,
        *,
        credentials: Mapping[str, object],
        transit_urls: Mapping[str, str] | None = None,
    ) -> PublishReceipt:
        """Publish or schedule a Facebook Page Reel, Feed post, or Photo Story."""
        if request.platform != Platform.FACEBOOK:
            raise ValueError(
                f"DirectFacebookPublisher only supports Facebook, got {request.platform.value!r}"
            )
        assert_post_type_matches_platform(request.platform, request.post_type)
        validate_delivery_copy(
            Platform.FACEBOOK,
            title=request.title,
            text=request.text,
            tags=request.tags,
        )
        ai_disclosure = require_strict_bool(request.ai_disclosure, field="ai_disclosure")
        draft_mode = require_strict_bool(request.draft_mode, field="draft_mode")

        page_id = request.external_account_id.strip()
        transit_secrets = tuple(transit_urls.values()) if transit_urls else ()
        cred_secrets = collect_credential_secrets(credentials)
        page_token = await resolve_access_token(
            Platform.FACEBOOK,
            credentials,
            preferred_keys=("page_access_token", "access_token"),
            refresh_callback=self._refresh_callback,
        )
        redactions = (*cred_secrets, *transit_secrets, page_token)

        async with httpx.AsyncClient(
            transport=self._transport,
            timeout=self._timeout,
        ) as client:
            if request.post_type == PostType.FACEBOOK_REEL:
                return await self._publish_reel(
                    client,
                    page_id=page_id,
                    page_token=page_token,
                    request=request,
                    transit_urls=transit_urls,
                    ai_disclosure=ai_disclosure,
                    draft_mode=draft_mode,
                    redactions=redactions,
                )
            if request.post_type == PostType.FACEBOOK_FEED:
                return await self._publish_feed(
                    client,
                    page_id=page_id,
                    page_token=page_token,
                    request=request,
                    transit_urls=transit_urls,
                    ai_disclosure=ai_disclosure,
                    draft_mode=draft_mode,
                    redactions=redactions,
                )
            if request.post_type == PostType.FACEBOOK_STORY:
                return await self._publish_story(
                    client,
                    page_id=page_id,
                    page_token=page_token,
                    request=request,
                    transit_urls=transit_urls,
                    ai_disclosure=ai_disclosure,
                    redactions=redactions,
                )
        raise ValueError(f"Unsupported Facebook PostType: {request.post_type.value!r}")

    async def delete_remote(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> RemoteDeleteReceipt:
        """Delete a Facebook Page post/reel remotely; fails loud with DeleteFailedError."""
        if platform != Platform.FACEBOOK:
            raise ValueError(
                f"DirectFacebookPublisher only supports Facebook, got {platform.value!r}"
            )
        post_id = remote_post_id.strip()
        if not post_id:
            raise ValueError("remote_post_id must not be empty")

        cred_secrets = collect_credential_secrets(credentials)
        page_token = await resolve_access_token(
            Platform.FACEBOOK,
            credentials,
            preferred_keys=("page_access_token", "access_token"),
            refresh_callback=self._refresh_callback,
        )
        redactions = (*cred_secrets, page_token)

        try:
            async with httpx.AsyncClient(
                transport=self._transport,
                timeout=self._timeout,
            ) as client:
                resp = await client.delete(
                    f"{self._graph_base}/{post_id}",
                    params={"access_token": page_token},
                )
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DeleteFailedError(
                f"Facebook delete transport error for {post_id!r}: {detail}"
            ) from None

        if resp.status_code >= 400:
            detail = sanitize_error_text(resp.text, extra_redactions=redactions)[:300]
            raise DeleteFailedError(
                f"Facebook delete failed for {post_id!r} (HTTP {resp.status_code}): {detail}"
            )

        body = resp.json() if resp.content else {}
        if isinstance(body, dict) and body.get("success") is False:
            raise DeleteFailedError(f"Facebook delete returned success=false for {post_id!r}.")

        return RemoteDeleteReceipt(
            deleted=True,
            platform=Platform.FACEBOOK,
            remote_post_id=post_id,
            detail="deleted",
        )

    async def get_delivery_status(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> Mapping[str, object]:
        """Inspect remote Facebook post/reel presence and publication state."""
        if platform != Platform.FACEBOOK:
            raise ValueError(
                f"DirectFacebookPublisher only supports Facebook, got {platform.value!r}"
            )
        post_id = remote_post_id.strip()
        if not post_id:
            raise ValueError("remote_post_id must not be empty")

        cred_secrets = collect_credential_secrets(credentials)
        page_token = await resolve_access_token(
            Platform.FACEBOOK,
            credentials,
            preferred_keys=("page_access_token", "access_token"),
            refresh_callback=self._refresh_callback,
        )
        redactions = (*cred_secrets, page_token)

        try:
            async with httpx.AsyncClient(
                transport=self._transport,
                timeout=self._timeout,
            ) as client:
                resp = await client.get(
                    f"{self._graph_base}/{post_id}",
                    params={
                        "fields": "id,permalink_url,published,scheduled_publish_time,status",
                        "access_token": page_token,
                    },
                )
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"Facebook post.get transport error: {detail}",
                platform=Platform.FACEBOOK,
                retryable=True,
            ) from None

        if _is_meta_not_found(resp):
            return {
                "exists": False,
                "state": "not_found",
                "platform": Platform.FACEBOOK.value,
                "remote_post_id": post_id,
            }

        raise_for_meta_error(
            resp,
            platform=Platform.FACEBOOK,
            action="post.get",
            extra_redactions=redactions,
        )
        data = resp.json()
        published_flag = data.get("published")
        scheduled_ts = data.get("scheduled_publish_time")
        if published_flag is False and scheduled_ts:
            state = DeliveryState.SCHEDULED.value
        elif published_flag is False:
            state = DeliveryState.STAGED.value
        else:
            state = DeliveryState.PUBLISHED.value

        return {
            "exists": True,
            "state": state,
            "platform": Platform.FACEBOOK.value,
            "remote_post_id": str(data.get("id") or post_id),
            "permalink_url": data.get("permalink_url"),
            "scheduled_publish_time": scheduled_ts,
        }

    async def reply_to_comment(
        self,
        *,
        comment_id: str,
        message: str,
        credentials: Mapping[str, object],
        human_approved: bool = False,
        approved_by_actor: str | None = None,
    ) -> dict[str, object]:
        """Post a Facebook Page comment reply strictly gated on human approval."""
        cleaned_reply = assert_comment_reply_approved(
            human_approved=human_approved,
            approved_by_actor=approved_by_actor,
            platform=Platform.FACEBOOK,
            reply_text=message,
        )
        cleaned_comment_id = comment_id.strip()
        if not cleaned_comment_id:
            raise ValueError("comment_id must not be empty")

        cred_secrets = collect_credential_secrets(credentials)
        page_token = await resolve_access_token(
            Platform.FACEBOOK,
            credentials,
            preferred_keys=("page_access_token", "access_token"),
            refresh_callback=self._refresh_callback,
        )
        redactions = (*cred_secrets, page_token)

        try:
            async with httpx.AsyncClient(
                transport=self._transport,
                timeout=self._timeout,
            ) as client:
                resp = await client.post(
                    f"{self._graph_base}/{cleaned_comment_id}/comments",
                    data={"message": cleaned_reply, "access_token": page_token},
                )
                raise_for_meta_error(
                    resp,
                    platform=Platform.FACEBOOK,
                    action="fb.comments.reply",
                    extra_redactions=redactions,
                )
                payload = resp.json()
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"Facebook comments.reply transport error: {detail}",
                platform=Platform.FACEBOOK,
                retryable=True,
            ) from None

        return {
            "id": str(payload.get("id") or ""),
            "comment_id": cleaned_comment_id,
            "platform": Platform.FACEBOOK.value,
        }

    # ------------------------------------------------------------------
    # Internal Format Helpers
    # ------------------------------------------------------------------

    async def _publish_reel(
        self,
        client: httpx.AsyncClient,
        *,
        page_id: str,
        page_token: str,
        request: PublishRequest,
        transit_urls: Mapping[str, str] | None,
        ai_disclosure: bool,
        draft_mode: bool,
        redactions: Iterable[str],
    ) -> PublishReceipt:
        media = await self._resolve_media_bytes(
            client,
            request=request,
            transit_urls=transit_urls,
            bytes_key="video_bytes",
            path_key="video_path",
            default_filename="reel.mp4",
            default_mime="video/mp4",
            required=True,
            redactions=redactions,
        )
        if media is None:
            raise DirectPublisherError(
                "No video payload supplied for Facebook Reel.",
                platform=Platform.FACEBOOK,
            )
        video_bytes, _filename, _mime = media

        try:
            start_resp = await client.post(
                f"{self._graph_base}/{page_id}/video_reels",
                data={"upload_phase": "start", "access_token": page_token},
            )
            raise_for_meta_error(
                start_resp,
                platform=Platform.FACEBOOK,
                action="video_reels.start",
                extra_redactions=redactions,
            )
            start_data = start_resp.json()
            video_id = str(start_data["video_id"])
            upload_url = str(start_data["upload_url"])
            upload_redactions = (*redactions, upload_url)

            up_resp = await client.post(
                upload_url,
                headers={
                    "Authorization": f"OAuth {page_token}",
                    "offset": "0",
                    "file_size": str(len(video_bytes)),
                    "Content-Type": "application/octet-stream",
                },
                content=video_bytes,
            )
            raise_for_meta_error(
                up_resp,
                platform=Platform.FACEBOOK,
                action="video_reels.upload",
                extra_redactions=upload_redactions,
            )

            finish_data: dict[str, str] = {
                "upload_phase": "finish",
                "video_id": video_id,
                "description": request.text,
                "is_ai_generated": "true" if ai_disclosure else "false",
                "access_token": page_token,
            }
            if request.title:
                finish_data["title"] = request.title
            if draft_mode:
                finish_data["video_state"] = "DRAFT"
            elif request.scheduled_for is not None:
                finish_data["video_state"] = "SCHEDULED"
                finish_data["scheduled_publish_time"] = str(int(request.scheduled_for.timestamp()))
            else:
                finish_data["video_state"] = "PUBLISHED"

            fin_resp = await client.post(
                f"{self._graph_base}/{page_id}/video_reels",
                data=finish_data,
            )
            raise_for_meta_error(
                fin_resp,
                platform=Platform.FACEBOOK,
                action="video_reels.finish",
                extra_redactions=upload_redactions,
            )
            fin_json = fin_resp.json()
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"Facebook Reel publish transport error: {detail}",
                platform=Platform.FACEBOOK,
                retryable=True,
            ) from None

        await self._maybe_upload_cover(
            client,
            video_id=video_id,
            page_token=page_token,
            extra=request.extra,
            redactions=redactions,
        )

        if draft_mode:
            state = DeliveryState.STAGED
        elif request.scheduled_for is not None:
            state = DeliveryState.SCHEDULED
        else:
            state = DeliveryState.PUBLISHED

        return PublishReceipt(
            state=state,
            remote_post_id=video_id,
            remote_url=f"https://www.facebook.com/reel/{video_id}/",
            scheduled_for=request.scheduled_for if state == DeliveryState.SCHEDULED else None,
            published_at=datetime.now(UTC) if state == DeliveryState.PUBLISHED else None,
            ai_disclosure_sent=ai_disclosure,
            raw={"video_id": video_id, "success": fin_json.get("success", True)},
        )

    async def _publish_feed(
        self,
        client: httpx.AsyncClient,
        *,
        page_id: str,
        page_token: str,
        request: PublishRequest,
        transit_urls: Mapping[str, str] | None,
        ai_disclosure: bool,
        draft_mode: bool,
        redactions: Iterable[str],
    ) -> PublishReceipt:
        media = await self._resolve_media_bytes(
            client,
            request=request,
            transit_urls=transit_urls,
            bytes_key="photo_bytes",
            path_key="photo_path",
            default_filename="photo.jpg",
            default_mime="image/jpeg",
            required=False,
            redactions=redactions,
        )

        try:
            if media is not None:
                photo_bytes, filename, mime = media
                data: dict[str, str] = {
                    "caption": request.text,
                    "access_token": page_token,
                }
                if draft_mode:
                    data["published"] = "false"
                elif request.scheduled_for is not None:
                    data["published"] = "false"
                    data["scheduled_publish_time"] = str(int(request.scheduled_for.timestamp()))
                resp = await client.post(
                    f"{self._graph_base}/{page_id}/photos",
                    data=data,
                    files={"source": (filename, photo_bytes, mime)},
                )
                raise_for_meta_error(
                    resp,
                    platform=Platform.FACEBOOK,
                    action="page.photos",
                    extra_redactions=redactions,
                )
            else:
                payload: dict[str, str] = {
                    "message": request.text,
                    "access_token": page_token,
                }
                link = request.extra.get("link")
                if isinstance(link, str) and link.strip():
                    payload["link"] = link.strip()
                if draft_mode:
                    payload["published"] = "false"
                elif request.scheduled_for is not None:
                    payload["published"] = "false"
                    payload["scheduled_publish_time"] = str(int(request.scheduled_for.timestamp()))
                resp = await client.post(f"{self._graph_base}/{page_id}/feed", data=payload)
                raise_for_meta_error(
                    resp,
                    platform=Platform.FACEBOOK,
                    action="page.feed",
                    extra_redactions=redactions,
                )
            result = resp.json()
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"Facebook feed publish transport error: {detail}",
                platform=Platform.FACEBOOK,
                retryable=True,
            ) from None

        post_id = str(result.get("post_id") or result.get("id") or "").strip()
        if not post_id:
            raise DirectPublisherError(
                "Facebook feed response omitted post id.",
                platform=Platform.FACEBOOK,
            )

        if draft_mode:
            state = DeliveryState.STAGED
        elif request.scheduled_for is not None:
            state = DeliveryState.SCHEDULED
        else:
            state = DeliveryState.PUBLISHED

        return PublishReceipt(
            state=state,
            remote_post_id=post_id,
            scheduled_for=request.scheduled_for if state == DeliveryState.SCHEDULED else None,
            published_at=datetime.now(UTC) if state == DeliveryState.PUBLISHED else None,
            ai_disclosure_sent=ai_disclosure,
            raw={"post_id": post_id},
        )

    async def _publish_story(
        self,
        client: httpx.AsyncClient,
        *,
        page_id: str,
        page_token: str,
        request: PublishRequest,
        transit_urls: Mapping[str, str] | None,
        ai_disclosure: bool,
        redactions: Iterable[str],
    ) -> PublishReceipt:
        media = await self._resolve_media_bytes(
            client,
            request=request,
            transit_urls=transit_urls,
            bytes_key="photo_bytes",
            path_key="photo_path",
            default_filename="story.jpg",
            default_mime="image/jpeg",
            required=True,
            redactions=redactions,
        )
        if media is None:
            raise DirectPublisherError(
                "No photo payload supplied for Facebook Story.",
                platform=Platform.FACEBOOK,
            )
        photo_bytes, filename, mime = media

        try:
            up_resp = await client.post(
                f"{self._graph_base}/{page_id}/photos",
                data={"published": "false", "access_token": page_token},
                files={"source": (filename, photo_bytes, mime)},
            )
            raise_for_meta_error(
                up_resp,
                platform=Platform.FACEBOOK,
                action="story.photo_upload",
                extra_redactions=redactions,
            )
            photo_id = str(up_resp.json()["id"])

            story_resp = await client.post(
                f"{self._graph_base}/{page_id}/photo_stories",
                data={"photo_id": photo_id, "access_token": page_token},
            )
            raise_for_meta_error(
                story_resp,
                platform=Platform.FACEBOOK,
                action="page.photo_stories",
                extra_redactions=redactions,
            )
            story_data = story_resp.json()
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"Facebook story publish transport error: {detail}",
                platform=Platform.FACEBOOK,
                retryable=True,
            ) from None

        post_id = str(story_data.get("post_id") or story_data.get("id") or photo_id).strip()
        return PublishReceipt(
            state=DeliveryState.PUBLISHED,
            remote_post_id=post_id,
            remote_container_id=photo_id,
            published_at=datetime.now(UTC),
            ai_disclosure_sent=ai_disclosure,
            raw={"post_id": post_id, "photo_id": photo_id},
        )

    async def _maybe_upload_cover(
        self,
        client: httpx.AsyncClient,
        *,
        video_id: str,
        page_token: str,
        extra: Mapping[str, object],
        redactions: Iterable[str],
    ) -> None:
        cover_bytes: bytes | None = None
        filename = "cover.jpg"
        mime = "image/jpeg"

        raw_cover = extra.get("cover_bytes")
        if isinstance(raw_cover, bytes):
            cover_bytes = raw_cover
        else:
            raw_path = extra.get("cover_path")
            if isinstance(raw_path, (str, Path)) and str(raw_path).strip():
                path = Path(raw_path)
                if not await asyncio.to_thread(path.is_file):
                    raise FileNotFoundError(f"Facebook cover file not found: {path.name}")
                filename = path.name
                guessed, _ = mimetypes.guess_type(path.name)
                mime = guessed or "image/jpeg"
                cover_bytes = await asyncio.to_thread(path.read_bytes)

        if cover_bytes is None:
            return

        try:
            resp = await client.post(
                f"{self._graph_base}/{video_id}/thumbnails",
                data={"access_token": page_token, "is_preferred": "true"},
                files={"source": (filename, cover_bytes, mime)},
            )
            raise_for_meta_error(
                resp,
                platform=Platform.FACEBOOK,
                action="video.thumbnails",
                extra_redactions=redactions,
            )
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"Facebook video thumbnail transport error: {detail}",
                platform=Platform.FACEBOOK,
                retryable=True,
            ) from None

    async def _resolve_media_bytes(
        self,
        client: httpx.AsyncClient,
        *,
        request: PublishRequest,
        transit_urls: Mapping[str, str] | None,
        bytes_key: str,
        path_key: str,
        default_filename: str,
        default_mime: str,
        required: bool,
        redactions: Iterable[str],
    ) -> tuple[bytes, str, str] | None:
        if self._media_resolver is not None:
            return await self._media_resolver(request, transit_urls)

        raw_bytes = request.extra.get(bytes_key)
        if isinstance(raw_bytes, bytes):
            mime = str(request.extra.get("mime_type") or default_mime)
            return raw_bytes, default_filename, mime

        raw_path = request.extra.get(path_key)
        if isinstance(raw_path, (str, Path)) and str(raw_path).strip():
            path = Path(raw_path)
            if not await asyncio.to_thread(path.is_file):
                raise FileNotFoundError(f"Facebook media file not found: {path.name}")
            guessed, _ = mimetypes.guess_type(path.name)
            return await asyncio.to_thread(path.read_bytes), path.name, guessed or default_mime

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
                        f"Failed fetching staged Facebook media (HTTP {dl_resp.status_code}).",
                        platform=Platform.FACEBOOK,
                        status_code=dl_resp.status_code,
                        retryable=dl_resp.status_code >= 500,
                    )
                guessed, _ = mimetypes.guess_type(chosen_key)
                mime = dl_resp.headers.get("content-type") or guessed or default_mime
                return dl_resp.content, Path(chosen_key).name or default_filename, mime
            except httpx.HTTPError as exc:
                detail = sanitize_error_text(str(exc), extra_redactions=(*redactions, presigned))
                raise DirectPublisherError(
                    f"Transport error fetching staged Facebook media: {detail}",
                    platform=Platform.FACEBOOK,
                    retryable=True,
                ) from None

        for uri in request.media_uris:
            file_path = _file_uri_to_path(uri)
            if file_path is not None and await asyncio.to_thread(file_path.is_file):
                guessed, _ = mimetypes.guess_type(file_path.name)
                return (
                    await asyncio.to_thread(file_path.read_bytes),
                    file_path.name,
                    guessed or default_mime,
                )

        if required:
            raise DirectPublisherError(
                f"No media payload supplied for Facebook {request.post_type.value}.",
                platform=Platform.FACEBOOK,
            )
        return None
