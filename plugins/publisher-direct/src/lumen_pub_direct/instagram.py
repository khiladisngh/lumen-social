"""Direct Instagram Graph API publisher plugin with R2 transit URL contract & delete refusal."""

from __future__ import annotations

import asyncio
import mimetypes
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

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

PLUGIN_ID = "direct-instagram"
PLUGIN_VERSION = "0.1.0"

_VIDEO_EXTENSIONS = frozenset({".mp4", ".mov", ".m4v", ".webm"})


def _is_video_key(key: str, *, default: bool = False) -> bool:
    suffix = Path(key).suffix.lower()
    if suffix in _VIDEO_EXTENSIONS:
        return True
    guessed, _ = mimetypes.guess_type(key)
    if guessed:
        return guessed.startswith("video/")
    return default


def _ordered_transit_items(
    request: PublishRequest,
    transit_urls: Mapping[str, str] | None,
) -> list[tuple[str, str]]:
    if not transit_urls:
        return []
    ordered: list[tuple[str, str]] = []
    seen: set[str] = set()
    for key in request.r2_keys:
        if key in transit_urls and key not in seen:
            ordered.append((key, transit_urls[key]))
            seen.add(key)
    for key, url in transit_urls.items():
        if key not in seen:
            ordered.append((key, url))
            seen.add(key)
    return ordered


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


class DirectInstagramPublisher:
    """Direct Instagram Graph API PublisherPlugin using ephemeral private R2 transit URLs."""

    def __init__(
        self,
        *,
        graph_version: str = DEFAULT_META_GRAPH_VERSION,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout_seconds: float = 120.0,
        poll_interval_seconds: float = 2.0,
        poll_timeout_seconds: float = 180.0,
        refresh_callback: TokenRefreshCallback | None = None,
    ) -> None:
        self._graph_version = validate_graph_version(graph_version)
        self._graph_base = f"https://graph.facebook.com/{self._graph_version}"
        self._transport = transport
        self._timeout = httpx.Timeout(timeout_seconds)
        self._poll_interval = max(0.0, poll_interval_seconds)
        self._poll_timeout = max(0.0, poll_timeout_seconds)
        self._refresh_callback = refresh_callback
        self._manifest = PluginManifest(
            plugin_id=PLUGIN_ID,
            kind=PluginKind.PUBLISHER,
            version=PLUGIN_VERSION,
            display_name="Direct Instagram Publisher",
            description=(
                "Direct Instagram Professional Graph API publisher for Reels, Images, "
                "Carousels, Stories, and human-gated comment replies."
            ),
            supported_platforms=(Platform.INSTAGRAM,),
            required_capabilities=["oauth:meta", "transit:r2", "instagram:publish"],
        )

    @property
    def manifest(self) -> PluginManifest:
        return self._manifest

    def backend(self) -> PublisherBackend:
        return PublisherBackend.DIRECT

    def supported_platforms(self) -> frozenset[Platform]:
        return frozenset({Platform.INSTAGRAM})

    async def publish_or_schedule(
        self,
        request: PublishRequest,
        *,
        credentials: Mapping[str, object],
        transit_urls: Mapping[str, str] | None = None,
    ) -> PublishReceipt:
        """Create, poll, and publish an Instagram container without ever leaking transit URLs."""
        if request.platform != Platform.INSTAGRAM:
            raise ValueError(
                f"DirectInstagramPublisher only supports Instagram, got {request.platform.value!r}"
            )
        assert_post_type_matches_platform(request.platform, request.post_type)
        validate_delivery_copy(
            Platform.INSTAGRAM,
            title=request.title,
            text=request.text,
            tags=request.tags,
        )
        ai_disclosure = require_strict_bool(request.ai_disclosure, field="ai_disclosure")
        draft_mode = require_strict_bool(request.draft_mode, field="draft_mode")
        share_to_feed = require_strict_bool(
            request.extra.get("share_to_feed", True),
            field="share_to_feed",
        )

        ig_user_id = request.external_account_id.strip()
        transit_items = _ordered_transit_items(request, transit_urls)
        sensitive_urls = tuple(url for _, url in transit_items)
        cred_secrets = collect_credential_secrets(credentials)
        access_token = await resolve_access_token(
            Platform.INSTAGRAM,
            credentials,
            preferred_keys=("access_token",),
            refresh_callback=self._refresh_callback,
        )
        redactions = (*cred_secrets, *sensitive_urls, access_token)

        async with httpx.AsyncClient(
            transport=self._transport,
            timeout=self._timeout,
        ) as client:
            if request.post_type == PostType.INSTAGRAM_REEL:
                container_id = await self._stage_reel_container(
                    client,
                    ig_user_id=ig_user_id,
                    access_token=access_token,
                    request=request,
                    transit_items=transit_items,
                    ai_disclosure=ai_disclosure,
                    share_to_feed=share_to_feed,
                    redactions=redactions,
                )
            elif request.post_type == PostType.INSTAGRAM_IMAGE:
                container_id = await self._stage_single_media_container(
                    client,
                    ig_user_id=ig_user_id,
                    access_token=access_token,
                    caption=request.text,
                    transit_items=transit_items,
                    ai_disclosure=ai_disclosure,
                    media_type=None,
                    redactions=redactions,
                )
            elif request.post_type == PostType.INSTAGRAM_STORY:
                container_id = await self._stage_single_media_container(
                    client,
                    ig_user_id=ig_user_id,
                    access_token=access_token,
                    caption="",
                    transit_items=transit_items,
                    ai_disclosure=ai_disclosure,
                    media_type="STORIES",
                    redactions=redactions,
                )
            elif request.post_type == PostType.INSTAGRAM_CAROUSEL:
                container_id = await self._stage_carousel_container(
                    client,
                    ig_user_id=ig_user_id,
                    access_token=access_token,
                    caption=request.text,
                    transit_items=transit_items,
                    ai_disclosure=ai_disclosure,
                    redactions=redactions,
                )
            else:
                raise ValueError(f"Unsupported Instagram PostType: {request.post_type.value!r}")

            await self._wait_container_finished(
                client,
                container_id=container_id,
                access_token=access_token,
                redactions=redactions,
            )

            if draft_mode:
                return PublishReceipt(
                    state=DeliveryState.STAGED,
                    remote_container_id=container_id,
                    remote_post_id=None,
                    ai_disclosure_sent=ai_disclosure,
                    raw={"container_id": container_id, "draft_mode": True},
                )

            try:
                pub_resp = await client.post(
                    f"{self._graph_base}/{ig_user_id}/media_publish",
                    data={"creation_id": container_id, "access_token": access_token},
                )
                raise_for_meta_error(
                    pub_resp,
                    platform=Platform.INSTAGRAM,
                    action="ig.media_publish",
                    extra_redactions=redactions,
                )
                pub_data = pub_resp.json()
            except httpx.HTTPError as exc:
                detail = sanitize_error_text(str(exc), extra_redactions=redactions)
                raise DirectPublisherError(
                    f"Instagram media_publish transport error: {detail}",
                    platform=Platform.INSTAGRAM,
                    retryable=True,
                ) from None

            media_id = str(pub_data.get("id") or "").strip()
            if not media_id:
                raise DirectPublisherError(
                    "Instagram media_publish response omitted media id.",
                    platform=Platform.INSTAGRAM,
                )

        return PublishReceipt(
            state=DeliveryState.PUBLISHED,
            remote_post_id=media_id,
            remote_container_id=container_id,
            published_at=datetime.now(UTC),
            ai_disclosure_sent=ai_disclosure,
            raw={"media_id": media_id, "container_id": container_id},
        )

    async def delete_remote(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> RemoteDeleteReceipt:
        """Explicitly refuse remote delete: Instagram Graph API forbids deleting published posts."""
        _ = credentials
        if platform != Platform.INSTAGRAM:
            raise ValueError(
                f"DirectInstagramPublisher only supports Instagram, got {platform.value!r}"
            )
        cleaned_id = remote_post_id.strip()
        if not cleaned_id:
            raise ValueError("remote_post_id must not be empty")
        raise DeleteFailedError(
            f"Instagram Graph API forbids programmatic deletion of published post {cleaned_id!r}; "
            "manual deletion in Instagram is required before recall clearance."
        )

    async def get_delivery_status(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> Mapping[str, object]:
        """Query Instagram Graph API for a published media object's live status."""
        if platform != Platform.INSTAGRAM:
            raise ValueError(
                f"DirectInstagramPublisher only supports Instagram, got {platform.value!r}"
            )
        media_id = remote_post_id.strip()
        if not media_id:
            raise ValueError("remote_post_id must not be empty")

        cred_secrets = collect_credential_secrets(credentials)
        access_token = await resolve_access_token(
            Platform.INSTAGRAM,
            credentials,
            preferred_keys=("access_token",),
            refresh_callback=self._refresh_callback,
        )
        redactions = (*cred_secrets, access_token)

        try:
            async with httpx.AsyncClient(
                transport=self._transport,
                timeout=self._timeout,
            ) as client:
                resp = await client.get(
                    f"{self._graph_base}/{media_id}",
                    params={
                        "fields": "id,permalink,media_type,timestamp,is_ai_generated",
                        "access_token": access_token,
                    },
                )
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"Instagram media_get transport error: {detail}",
                platform=Platform.INSTAGRAM,
                retryable=True,
            ) from None

        if _is_meta_not_found(resp):
            return {
                "exists": False,
                "state": "not_found",
                "platform": Platform.INSTAGRAM.value,
                "remote_post_id": media_id,
            }

        raise_for_meta_error(
            resp,
            platform=Platform.INSTAGRAM,
            action="ig.media_get",
            extra_redactions=redactions,
        )
        data = resp.json()
        return {
            "exists": True,
            "state": DeliveryState.PUBLISHED.value,
            "platform": Platform.INSTAGRAM.value,
            "remote_post_id": str(data.get("id") or media_id),
            "permalink": data.get("permalink"),
            "media_type": data.get("media_type"),
            "timestamp": data.get("timestamp"),
            "is_ai_generated": data.get("is_ai_generated"),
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
        """Reply to an Instagram comment strictly gated on explicit human approval."""
        cleaned_reply = assert_comment_reply_approved(
            human_approved=human_approved,
            approved_by_actor=approved_by_actor,
            platform=Platform.INSTAGRAM,
            reply_text=message,
        )
        cleaned_comment_id = comment_id.strip()
        if not cleaned_comment_id:
            raise ValueError("comment_id must not be empty")

        cred_secrets = collect_credential_secrets(credentials)
        access_token = await resolve_access_token(
            Platform.INSTAGRAM,
            credentials,
            preferred_keys=("access_token",),
            refresh_callback=self._refresh_callback,
        )
        redactions = (*cred_secrets, access_token)

        try:
            async with httpx.AsyncClient(
                transport=self._transport,
                timeout=self._timeout,
            ) as client:
                resp = await client.post(
                    f"{self._graph_base}/{cleaned_comment_id}/replies",
                    data={"message": cleaned_reply, "access_token": access_token},
                )
                raise_for_meta_error(
                    resp,
                    platform=Platform.INSTAGRAM,
                    action="ig.comments.reply",
                    extra_redactions=redactions,
                )
                payload = resp.json()
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"Instagram comments.reply transport error: {detail}",
                platform=Platform.INSTAGRAM,
                retryable=True,
            ) from None

        return {
            "id": str(payload.get("id") or ""),
            "comment_id": cleaned_comment_id,
            "platform": Platform.INSTAGRAM.value,
        }

    # ------------------------------------------------------------------
    # Internal Container Staging Helpers
    # ------------------------------------------------------------------

    async def _stage_reel_container(
        self,
        client: httpx.AsyncClient,
        *,
        ig_user_id: str,
        access_token: str,
        request: PublishRequest,
        transit_items: list[tuple[str, str]],
        ai_disclosure: bool,
        share_to_feed: bool,
        redactions: Iterable[str],
    ) -> str:
        # Prefer ephemeral R2 transit URL contract; fall back to direct rupload for raw video bytes.
        raw_bytes = request.extra.get("video_bytes")
        raw_path = request.extra.get("video_path")
        cover_key = str(request.extra.get("cover_r2_key") or "").strip()

        if transit_items and not (isinstance(raw_bytes, bytes) or raw_path):
            video_url = transit_items[0][1]
            cover_url: str | None = None
            if cover_key:
                for key, url in transit_items:
                    if key == cover_key:
                        cover_url = url
                        break
            elif len(transit_items) > 1:
                cover_url = transit_items[1][1]

            payload: dict[str, str] = {
                "media_type": "REELS",
                "video_url": video_url,
                "caption": request.text,
                "share_to_feed": "true" if share_to_feed else "false",
                "is_ai_generated": "true" if ai_disclosure else "false",
                "access_token": access_token,
            }
            if cover_url is not None:
                payload["cover_url"] = cover_url
            try:
                resp = await client.post(f"{self._graph_base}/{ig_user_id}/media", data=payload)
                raise_for_meta_error(
                    resp,
                    platform=Platform.INSTAGRAM,
                    action="ig.reel_create",
                    extra_redactions=redactions,
                )
                return str(resp.json()["id"])
            except httpx.HTTPError as exc:
                detail = sanitize_error_text(str(exc), extra_redactions=redactions)
                raise DirectPublisherError(
                    f"Instagram reel container transport error: {detail}",
                    platform=Platform.INSTAGRAM,
                    retryable=True,
                ) from None

        video_bytes: bytes | None = None
        if isinstance(raw_bytes, bytes):
            video_bytes = raw_bytes
        elif isinstance(raw_path, (str, Path)) and str(raw_path).strip():
            path = Path(raw_path)
            if not await asyncio.to_thread(path.is_file):
                raise FileNotFoundError(f"Instagram Reel video not found: {path.name}")
            video_bytes = await asyncio.to_thread(path.read_bytes)

        if video_bytes is None:
            raise DirectPublisherError(
                "Instagram Reel requires a private R2 transit URL in transit_urls "
                "or direct video_bytes/video_path.",
                platform=Platform.INSTAGRAM,
            )

        create_payload: dict[str, str] = {
            "media_type": "REELS",
            "upload_type": "resumable",
            "caption": request.text,
            "share_to_feed": "true" if share_to_feed else "false",
            "is_ai_generated": "true" if ai_disclosure else "false",
            "access_token": access_token,
        }
        if transit_items:
            create_payload["cover_url"] = transit_items[0][1]

        try:
            create_resp = await client.post(
                f"{self._graph_base}/{ig_user_id}/media",
                data=create_payload,
            )
            raise_for_meta_error(
                create_resp,
                platform=Platform.INSTAGRAM,
                action="ig.reel_create",
                extra_redactions=redactions,
            )
            cdata = create_resp.json()
            container_id = str(cdata["id"])
            upload_uri = str(
                cdata.get("uri")
                or f"https://rupload.facebook.com/ig-api-upload/{self._graph_version}/{container_id}"
            )
            up_resp = await client.post(
                upload_uri,
                headers={
                    "Authorization": f"OAuth {access_token}",
                    "offset": "0",
                    "file_size": str(len(video_bytes)),
                    "Content-Type": "application/octet-stream",
                },
                content=video_bytes,
            )
            raise_for_meta_error(
                up_resp,
                platform=Platform.INSTAGRAM,
                action="ig.reel_rupload",
                extra_redactions=(*redactions, upload_uri),
            )
            return container_id
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"Instagram reel rupload transport error: {detail}",
                platform=Platform.INSTAGRAM,
                retryable=True,
            ) from None

    async def _stage_single_media_container(
        self,
        client: httpx.AsyncClient,
        *,
        ig_user_id: str,
        access_token: str,
        caption: str,
        transit_items: list[tuple[str, str]],
        ai_disclosure: bool,
        media_type: str | None,
        redactions: Iterable[str],
    ) -> str:
        if not transit_items:
            raise DirectPublisherError(
                "Instagram image/story publishing requires a private R2 transit URL "
                "in transit_urls.",
                platform=Platform.INSTAGRAM,
            )
        key, url = transit_items[0]
        is_video = media_type == "STORIES" and _is_video_key(key)
        payload: dict[str, str] = {
            ("video_url" if is_video else "image_url"): url,
            "is_ai_generated": "true" if ai_disclosure else "false",
            "access_token": access_token,
        }
        if caption and media_type != "STORIES":
            payload["caption"] = caption
        if media_type:
            payload["media_type"] = media_type

        try:
            resp = await client.post(f"{self._graph_base}/{ig_user_id}/media", data=payload)
            raise_for_meta_error(
                resp,
                platform=Platform.INSTAGRAM,
                action="ig.image_create",
                extra_redactions=redactions,
            )
            return str(resp.json()["id"])
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"Instagram media container transport error: {detail}",
                platform=Platform.INSTAGRAM,
                retryable=True,
            ) from None

    async def _stage_carousel_container(
        self,
        client: httpx.AsyncClient,
        *,
        ig_user_id: str,
        access_token: str,
        caption: str,
        transit_items: list[tuple[str, str]],
        ai_disclosure: bool,
        redactions: Iterable[str],
    ) -> str:
        if not (2 <= len(transit_items) <= 10):
            raise ValueError("Instagram carousels require between 2 and 10 transit media items.")

        child_ids: list[str] = []
        try:
            for key, url in transit_items:
                is_video = _is_video_key(key)
                child_data: dict[str, str] = {
                    ("video_url" if is_video else "image_url"): url,
                    "is_carousel_item": "true",
                    "access_token": access_token,
                }
                if is_video:
                    child_data["media_type"] = "VIDEO"
                resp = await client.post(f"{self._graph_base}/{ig_user_id}/media", data=child_data)
                raise_for_meta_error(
                    resp,
                    platform=Platform.INSTAGRAM,
                    action="ig.carousel_child",
                    extra_redactions=redactions,
                )
                child_ids.append(str(resp.json()["id"]))

            parent_resp = await client.post(
                f"{self._graph_base}/{ig_user_id}/media",
                data={
                    "media_type": "CAROUSEL",
                    "children": ",".join(child_ids),
                    "caption": caption,
                    "is_ai_generated": "true" if ai_disclosure else "false",
                    "access_token": access_token,
                },
            )
            raise_for_meta_error(
                parent_resp,
                platform=Platform.INSTAGRAM,
                action="ig.carousel_parent",
                extra_redactions=redactions,
            )
            return str(parent_resp.json()["id"])
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"Instagram carousel transport error: {detail}",
                platform=Platform.INSTAGRAM,
                retryable=True,
            ) from None

    async def _wait_container_finished(
        self,
        client: httpx.AsyncClient,
        *,
        container_id: str,
        access_token: str,
        redactions: Iterable[str],
    ) -> dict[str, Any]:
        elapsed = 0.0
        attempts = 0
        max_attempts = 100
        while elapsed <= self._poll_timeout and attempts < max_attempts:
            attempts += 1
            try:
                resp = await client.get(
                    f"{self._graph_base}/{container_id}",
                    params={"fields": "status_code,status", "access_token": access_token},
                )
                raise_for_meta_error(
                    resp,
                    platform=Platform.INSTAGRAM,
                    action="ig.container_status",
                    extra_redactions=redactions,
                )
                info = dict(resp.json())
            except httpx.HTTPError as exc:
                detail = sanitize_error_text(str(exc), extra_redactions=redactions)
                raise DirectPublisherError(
                    f"Instagram container status transport error: {detail}",
                    platform=Platform.INSTAGRAM,
                    retryable=True,
                ) from None

            code = str(info.get("status_code") or "").upper()
            if code == "FINISHED":
                return info
            if code in {"ERROR", "EXPIRED"}:
                safe_info = sanitize_error_text(str(info), extra_redactions=redactions)
                raise DirectPublisherError(
                    f"Instagram container {container_id!r} failed: {safe_info}",
                    platform=Platform.INSTAGRAM,
                )
            if self._poll_interval <= 0.0:
                continue
            if elapsed + self._poll_interval > self._poll_timeout:
                break
            await asyncio.sleep(self._poll_interval)
            elapsed += self._poll_interval

        raise DirectPublisherError(
            f"Timed out waiting for Instagram container {container_id!r}.",
            platform=Platform.INSTAGRAM,
            retryable=True,
        )
