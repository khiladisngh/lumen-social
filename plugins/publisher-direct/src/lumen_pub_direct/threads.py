"""Direct Meta Threads API publisher plugin with R2 transit URL contract."""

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
    DirectPublisherError,
    TokenRefreshCallback,
    assert_comment_reply_approved,
    collect_credential_secrets,
    raise_for_meta_error,
    resolve_access_token,
    sanitize_error_text,
)

PLUGIN_ID = "direct-threads"
PLUGIN_VERSION = "0.1.0"

THREADS_API_BASE = "https://graph.threads.net/v1.0"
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


def _is_threads_not_found(resp: httpx.Response) -> bool:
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


class DirectThreadsPublisher:
    """Direct Meta Threads API PublisherPlugin using ephemeral private R2 transit URLs."""

    def __init__(
        self,
        *,
        api_base: str = THREADS_API_BASE,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout_seconds: float = 120.0,
        poll_interval_seconds: float = 2.0,
        poll_timeout_seconds: float = 120.0,
        refresh_callback: TokenRefreshCallback | None = None,
    ) -> None:
        self._api_base = api_base.rstrip("/")
        self._transport = transport
        self._timeout = httpx.Timeout(timeout_seconds)
        self._poll_interval = max(0.0, poll_interval_seconds)
        self._poll_timeout = max(0.0, poll_timeout_seconds)
        self._refresh_callback = refresh_callback
        self._manifest = PluginManifest(
            plugin_id=PLUGIN_ID,
            kind=PluginKind.PUBLISHER,
            version=PLUGIN_VERSION,
            display_name="Direct Threads Publisher",
            description=(
                "Direct Meta Threads API publisher for Text, Image, Video, Carousel, "
                "verified deletes, and human-gated replies."
            ),
            supported_platforms=(Platform.THREADS,),
            required_capabilities=["oauth:threads", "transit:r2", "threads:publish"],
        )

    @property
    def manifest(self) -> PluginManifest:
        return self._manifest

    def backend(self) -> PublisherBackend:
        return PublisherBackend.DIRECT

    def supported_platforms(self) -> frozenset[Platform]:
        return frozenset({Platform.THREADS})

    async def publish_or_schedule(
        self,
        request: PublishRequest,
        *,
        credentials: Mapping[str, object],
        transit_urls: Mapping[str, str] | None = None,
    ) -> PublishReceipt:
        """Create, poll, and publish a Threads container without ever leaking transit URLs."""
        if request.platform != Platform.THREADS:
            raise ValueError(
                f"DirectThreadsPublisher only supports Threads, got {request.platform.value!r}"
            )
        assert_post_type_matches_platform(request.platform, request.post_type)
        validate_delivery_copy(
            Platform.THREADS,
            title=request.title,
            text=request.text,
            tags=request.tags,
        )
        ai_disclosure = require_strict_bool(request.ai_disclosure, field="ai_disclosure")
        draft_mode = require_strict_bool(request.draft_mode, field="draft_mode")

        threads_user_id = request.external_account_id.strip()
        transit_items = _ordered_transit_items(request, transit_urls)
        sensitive_urls = tuple(url for _, url in transit_items)
        cred_secrets = collect_credential_secrets(credentials)
        access_token = await resolve_access_token(
            Platform.THREADS,
            credentials,
            preferred_keys=("access_token",),
            refresh_callback=self._refresh_callback,
        )
        redactions = (*cred_secrets, *sensitive_urls, access_token)
        raw_reply_to = request.extra.get("reply_to_id")
        reply_to_id = str(raw_reply_to).strip() if isinstance(raw_reply_to, str) else ""

        async with httpx.AsyncClient(
            transport=self._transport,
            timeout=self._timeout,
        ) as client:
            if request.post_type == PostType.THREADS_TEXT:
                container_id = await self._stage_text_container(
                    client,
                    threads_user_id=threads_user_id,
                    access_token=access_token,
                    text=request.text,
                    ai_disclosure=ai_disclosure,
                    reply_to_id=reply_to_id or None,
                    redactions=redactions,
                )
            elif request.post_type in {PostType.THREADS_IMAGE, PostType.THREADS_VIDEO}:
                is_video = request.post_type == PostType.THREADS_VIDEO
                container_id = await self._stage_single_media_container(
                    client,
                    threads_user_id=threads_user_id,
                    access_token=access_token,
                    text=request.text,
                    transit_items=transit_items,
                    is_video=is_video,
                    ai_disclosure=ai_disclosure,
                    reply_to_id=reply_to_id or None,
                    redactions=redactions,
                )
                await self._wait_container_finished(
                    client,
                    container_id=container_id,
                    access_token=access_token,
                    redactions=redactions,
                )
            elif request.post_type == PostType.THREADS_CAROUSEL:
                container_id = await self._stage_carousel_container(
                    client,
                    threads_user_id=threads_user_id,
                    access_token=access_token,
                    text=request.text,
                    transit_items=transit_items,
                    ai_disclosure=ai_disclosure,
                    redactions=redactions,
                )
                await self._wait_container_finished(
                    client,
                    container_id=container_id,
                    access_token=access_token,
                    redactions=redactions,
                )
            else:
                raise ValueError(f"Unsupported Threads PostType: {request.post_type.value!r}")

            if draft_mode:
                return PublishReceipt(
                    state=DeliveryState.STAGED,
                    remote_container_id=container_id,
                    remote_post_id=None,
                    ai_disclosure_sent=ai_disclosure,
                    raw={"container_id": container_id, "draft_mode": True},
                )

            pub_data = await self._publish_container(
                client,
                threads_user_id=threads_user_id,
                container_id=container_id,
                access_token=access_token,
                redactions=redactions,
            )

        post_id = str(pub_data.get("id") or "").strip()
        if not post_id:
            raise DirectPublisherError(
                "Threads publish response omitted post id.",
                platform=Platform.THREADS,
            )

        return PublishReceipt(
            state=DeliveryState.PUBLISHED,
            remote_post_id=post_id,
            remote_container_id=container_id,
            published_at=datetime.now(UTC),
            ai_disclosure_sent=ai_disclosure,
            raw={"post_id": post_id, "container_id": container_id},
        )

    async def delete_remote(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> RemoteDeleteReceipt:
        """Delete a Threads post remotely; raises DeleteFailedError on failure."""
        if platform != Platform.THREADS:
            raise ValueError(
                f"DirectThreadsPublisher only supports Threads, got {platform.value!r}"
            )
        post_id = remote_post_id.strip()
        if not post_id:
            raise ValueError("remote_post_id must not be empty")

        cred_secrets = collect_credential_secrets(credentials)
        access_token = await resolve_access_token(
            Platform.THREADS,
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
                resp = await client.delete(
                    f"{self._api_base}/{post_id}",
                    params={"access_token": access_token},
                )
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DeleteFailedError(
                f"Threads delete transport error for {post_id!r}: {detail}"
            ) from None

        if resp.status_code >= 400:
            detail = sanitize_error_text(resp.text, extra_redactions=redactions)[:300]
            raise DeleteFailedError(
                f"Threads delete failed for {post_id!r} (HTTP {resp.status_code}): {detail}"
            )

        body = resp.json() if resp.content else {}
        if isinstance(body, dict) and (
            body.get("deleted") is False or body.get("success") is False
        ):
            raise DeleteFailedError(f"Threads delete returned negative status for {post_id!r}.")

        return RemoteDeleteReceipt(
            deleted=True,
            platform=Platform.THREADS,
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
        """Inspect remote Threads post presence and metadata."""
        if platform != Platform.THREADS:
            raise ValueError(
                f"DirectThreadsPublisher only supports Threads, got {platform.value!r}"
            )
        post_id = remote_post_id.strip()
        if not post_id:
            raise ValueError("remote_post_id must not be empty")

        cred_secrets = collect_credential_secrets(credentials)
        access_token = await resolve_access_token(
            Platform.THREADS,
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
                    f"{self._api_base}/{post_id}",
                    params={
                        "fields": "id,permalink,text,timestamp,media_type",
                        "access_token": access_token,
                    },
                )
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"Threads get_post transport error: {detail}",
                platform=Platform.THREADS,
                retryable=True,
            ) from None

        if _is_threads_not_found(resp):
            return {
                "exists": False,
                "state": "not_found",
                "platform": Platform.THREADS.value,
                "remote_post_id": post_id,
            }

        raise_for_meta_error(
            resp,
            platform=Platform.THREADS,
            action="threads.get",
            extra_redactions=redactions,
        )
        data = resp.json()
        return {
            "exists": True,
            "state": DeliveryState.PUBLISHED.value,
            "platform": Platform.THREADS.value,
            "remote_post_id": str(data.get("id") or post_id),
            "permalink": data.get("permalink"),
            "media_type": data.get("media_type"),
            "timestamp": data.get("timestamp"),
        }

    async def reply_to_comment(
        self,
        *,
        threads_user_id: str,
        reply_to_id: str,
        text: str,
        credentials: Mapping[str, object],
        human_approved: bool = False,
        approved_by_actor: str | None = None,
        ai_disclosure: bool = False,
    ) -> dict[str, object]:
        """Publish a Threads reply strictly gated on explicit human approval."""
        cleaned_reply = assert_comment_reply_approved(
            human_approved=human_approved,
            approved_by_actor=approved_by_actor,
            platform=Platform.THREADS,
            reply_text=text,
        )
        ai_flag = require_strict_bool(ai_disclosure, field="ai_disclosure")
        user_id = threads_user_id.strip()
        target_id = reply_to_id.strip()
        if not user_id or not target_id:
            raise ValueError("threads_user_id and reply_to_id must not be empty")

        cred_secrets = collect_credential_secrets(credentials)
        access_token = await resolve_access_token(
            Platform.THREADS,
            credentials,
            preferred_keys=("access_token",),
            refresh_callback=self._refresh_callback,
        )
        redactions = (*cred_secrets, access_token)

        async with httpx.AsyncClient(
            transport=self._transport,
            timeout=self._timeout,
        ) as client:
            cid = await self._stage_text_container(
                client,
                threads_user_id=user_id,
                access_token=access_token,
                text=cleaned_reply,
                ai_disclosure=ai_flag,
                reply_to_id=target_id,
                redactions=redactions,
            )
            pub = await self._publish_container(
                client,
                threads_user_id=user_id,
                container_id=cid,
                access_token=access_token,
                redactions=redactions,
            )

        return {
            "id": str(pub.get("id") or ""),
            "container_id": cid,
            "reply_to_id": target_id,
            "platform": Platform.THREADS.value,
        }

    # ------------------------------------------------------------------
    # Internal Container Staging & Publish Helpers
    # ------------------------------------------------------------------

    async def _stage_text_container(
        self,
        client: httpx.AsyncClient,
        *,
        threads_user_id: str,
        access_token: str,
        text: str,
        ai_disclosure: bool,
        reply_to_id: str | None,
        redactions: Iterable[str],
    ) -> str:
        data: dict[str, str] = {
            "media_type": "TEXT",
            "text": text,
            "is_made_with_ai": "true" if ai_disclosure else "false",
            "access_token": access_token,
        }
        if reply_to_id:
            data["reply_to_id"] = reply_to_id
        try:
            resp = await client.post(f"{self._api_base}/{threads_user_id}/threads", data=data)
            raise_for_meta_error(
                resp,
                platform=Platform.THREADS,
                action="threads.create_text",
                extra_redactions=redactions,
            )
            return str(resp.json()["id"])
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"Threads text container transport error: {detail}",
                platform=Platform.THREADS,
                retryable=True,
            ) from None

    async def _stage_single_media_container(
        self,
        client: httpx.AsyncClient,
        *,
        threads_user_id: str,
        access_token: str,
        text: str,
        transit_items: list[tuple[str, str]],
        is_video: bool,
        ai_disclosure: bool,
        reply_to_id: str | None,
        redactions: Iterable[str],
    ) -> str:
        if not transit_items:
            raise DirectPublisherError(
                "Threads media publishing requires a private R2 transit URL in transit_urls.",
                platform=Platform.THREADS,
            )
        _key, url = transit_items[0]
        payload: dict[str, str] = {
            "media_type": "VIDEO" if is_video else "IMAGE",
            ("video_url" if is_video else "image_url"): url,
            "text": text,
            "is_made_with_ai": "true" if ai_disclosure else "false",
            "access_token": access_token,
        }
        if reply_to_id:
            payload["reply_to_id"] = reply_to_id

        try:
            resp = await client.post(f"{self._api_base}/{threads_user_id}/threads", data=payload)
            raise_for_meta_error(
                resp,
                platform=Platform.THREADS,
                action="threads.create_single_media",
                extra_redactions=redactions,
            )
            return str(resp.json()["id"])
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"Threads media container transport error: {detail}",
                platform=Platform.THREADS,
                retryable=True,
            ) from None

    async def _stage_carousel_container(
        self,
        client: httpx.AsyncClient,
        *,
        threads_user_id: str,
        access_token: str,
        text: str,
        transit_items: list[tuple[str, str]],
        ai_disclosure: bool,
        redactions: Iterable[str],
    ) -> str:
        if not (2 <= len(transit_items) <= 20):
            raise ValueError("Threads carousels require between 2 and 20 transit media items.")

        child_ids: list[str] = []
        try:
            for key, url in transit_items:
                is_video = _is_video_key(key)
                resp = await client.post(
                    f"{self._api_base}/{threads_user_id}/threads",
                    data={
                        "media_type": "VIDEO" if is_video else "IMAGE",
                        ("video_url" if is_video else "image_url"): url,
                        "is_carousel_item": "true",
                        "access_token": access_token,
                    },
                )
                raise_for_meta_error(
                    resp,
                    platform=Platform.THREADS,
                    action="threads.carousel_item",
                    extra_redactions=redactions,
                )
                child_ids.append(str(resp.json()["id"]))

            parent_resp = await client.post(
                f"{self._api_base}/{threads_user_id}/threads",
                data={
                    "media_type": "CAROUSEL",
                    "children": ",".join(child_ids),
                    "text": text,
                    "is_made_with_ai": "true" if ai_disclosure else "false",
                    "access_token": access_token,
                },
            )
            raise_for_meta_error(
                parent_resp,
                platform=Platform.THREADS,
                action="threads.carousel_parent",
                extra_redactions=redactions,
            )
            return str(parent_resp.json()["id"])
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"Threads carousel transport error: {detail}",
                platform=Platform.THREADS,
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
                    f"{self._api_base}/{container_id}",
                    params={"fields": "status,error_message", "access_token": access_token},
                )
                raise_for_meta_error(
                    resp,
                    platform=Platform.THREADS,
                    action="threads.container_status",
                    extra_redactions=redactions,
                )
                info = dict(resp.json())
            except httpx.HTTPError as exc:
                detail = sanitize_error_text(str(exc), extra_redactions=redactions)
                raise DirectPublisherError(
                    f"Threads container status transport error: {detail}",
                    platform=Platform.THREADS,
                    retryable=True,
                ) from None

            status = str(info.get("status") or "").upper()
            if status == "FINISHED":
                return info
            if status in {"ERROR", "EXPIRED"}:
                safe_info = sanitize_error_text(str(info), extra_redactions=redactions)
                raise DirectPublisherError(
                    f"Threads container {container_id!r} failed: {safe_info}",
                    platform=Platform.THREADS,
                )
            if self._poll_interval <= 0.0:
                continue
            if elapsed + self._poll_interval > self._poll_timeout:
                break
            await asyncio.sleep(self._poll_interval)
            elapsed += self._poll_interval

        raise DirectPublisherError(
            f"Timed out waiting for Threads container {container_id!r}.",
            platform=Platform.THREADS,
            retryable=True,
        )

    async def _publish_container(
        self,
        client: httpx.AsyncClient,
        *,
        threads_user_id: str,
        container_id: str,
        access_token: str,
        redactions: Iterable[str],
    ) -> dict[str, Any]:
        try:
            resp = await client.post(
                f"{self._api_base}/{threads_user_id}/threads_publish",
                data={"creation_id": container_id, "access_token": access_token},
            )
            raise_for_meta_error(
                resp,
                platform=Platform.THREADS,
                action="threads.publish",
                extra_redactions=redactions,
            )
            return dict(resp.json())
        except httpx.HTTPError as exc:
            detail = sanitize_error_text(str(exc), extra_redactions=redactions)
            raise DirectPublisherError(
                f"Threads publish transport error: {detail}",
                platform=Platform.THREADS,
                retryable=True,
            ) from None
