from __future__ import annotations

import ast
import json
import tomllib
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from urllib.parse import parse_qs, urlsplit
from uuid import UUID, uuid4

import httpx
import pytest
from botocore.exceptions import ClientError
from lumen_pub_direct import (
    DirectFacebookPublisher,
    DirectInstagramPublisher,
    DirectPublisherError,
    DirectThreadsPublisher,
    DirectYouTubePublisher,
    OAuthExchangeError,
    OAuthTokenBundle,
    build_google_connect_url,
    build_meta_connect_url,
    build_threads_connect_url,
    exchange_google_code,
    exchange_meta_code,
    exchange_threads_code,
    refresh_google_token,
    refresh_meta_user_token,
    refresh_threads_token,
)
from pydantic import SecretStr
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from lumen_social.app.bus import SocialCommandBus
from lumen_social.domain.commands import (
    ApproveChannelLaunchCmd,
    CommissionSlotCmd,
    CreateChannelCmd,
    CreateSlotCmd,
    SubmitDailiesDecisionCmd,
    VerifiedActor,
)
from lumen_social.domain.dailies import DailiesCard, DailiesMediaAsset, PlatformPostPreview
from lumen_social.domain.publishing import current_pt_date
from lumen_social.domain.types import (
    ActorKind,
    DailiesDecision,
    DeleteFailedError,
    DeliveryState,
    GateRejectedError,
    HumanGateScope,
    LumenURI,
    PersonalAccountBlockedError,
    Platform,
    PostType,
    Provider,
    PublisherBackend,
    SlotHoldState,
    TextLimitError,
)
from lumen_social.infra.config import Settings
from lumen_social.infra.crypto import TokenCipher
from lumen_social.infra.db.models import (
    DeliveryRow,
    EventRow,
    QuotaBucketRow,
    R2TransitObjectRow,
    SlotRow,
)
from lumen_social.infra.dispatch import DispatchStatus, ReactiveDispatchWorker
from lumen_social.infra.logging import configure_logging
from lumen_social.infra.transit import R2TransitStore
from lumen_social.sdk import (
    PluginKind,
    PluginRegistry,
    PublishRequest,
    assert_publisher_plugin_conforms,
)


def _human_actor(actor_id: str = "operator-primary") -> VerifiedActor:
    return VerifiedActor(
        actor_id=actor_id,
        actor_kind=ActorKind.HUMAN,
        scopes=frozenset(scope.value for scope in HumanGateScope),
    )


def _agent_actor(actor_id: str = "planner-agent") -> VerifiedActor:
    return VerifiedActor(
        actor_id=actor_id,
        actor_kind=ActorKind.AGENT,
        scopes=frozenset({"channels:write", "slots:write", "deliveries:write"}),
    )


class _MockR2S3:
    def __init__(self, *, sig_marker: str = "DIRECT_SMOKE_R2_SIG_SECRET_999") -> None:
        self.sig_marker = sig_marker
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        self.objects[(str(kwargs["Bucket"]), str(kwargs["Key"]))] = bytes(kwargs["Body"])
        return {"ETag": "mock-etag"}

    def delete_object(self, **kwargs: Any) -> dict[str, Any]:
        self.objects.pop((str(kwargs["Bucket"]), str(kwargs["Key"])), None)
        return {"DeleteMarker": True}

    def head_object(self, **kwargs: Any) -> dict[str, Any]:
        key = (str(kwargs["Bucket"]), str(kwargs["Key"]))
        if key not in self.objects:
            raise ClientError(
                {
                    "Error": {"Code": "404", "Message": "Not Found"},
                    "ResponseMetadata": {"HTTPStatusCode": 404},
                },
                "HeadObject",
            )
        return {"ContentLength": len(self.objects[key])}

    def generate_presigned_url(
        self,
        client_method: str,
        Params: dict[str, Any] | None = None,
        ExpiresIn: int = 3600,
    ) -> str:
        _ = client_method
        params = Params or {}
        bucket = params.get("Bucket", "bucket")
        key = params.get("Key", "key")
        return (
            f"https://private-r2-direct.example/{bucket}/{key}"
            f"?X-Amz-Algorithm=AWS4-HMAC-SHA256"
            f"&X-Amz-Credential=AKIA_DIRECT_SECRET"
            f"&X-Amz-Signature={self.sig_marker}"
            f"&X-Amz-Expires={ExpiresIn}"
        )


def _make_multi_platform_card(
    *,
    slot_id: UUID,
    commission_order_id: UUID,
    channel_slug: str,
    scheduled_for: datetime,
    digest: str = "a" * 64,
) -> DailiesCard:
    return DailiesCard(
        slot_id=slot_id,
        channel_slug=channel_slug,
        commission_order_id=commission_order_id,
        deliverable_version=1,
        deliverable_digest_sha256=digest,
        episode_title="Why Deep Geothermal Wells Stay Hot",
        episode_caption="Primary-source breakdown of deep geothermal energy.",
        scheduled_for=scheduled_for,
        assets=(
            DailiesMediaAsset(
                slot_role="video",
                uri=LumenURI.parse(f"lumen://cas/sha256/{digest}"),
                sha256=digest,
                mime_type="video/mp4",
            ),
        ),
        platform_targets=(
            PlatformPostPreview(
                platform=Platform.YOUTUBE,
                post_type=PostType.YOUTUBE_SHORT,
                title="Why Deep Geothermal Wells Stay Hot",
                text="Primary-source breakdown of deep geothermal energy.",
                tags=("geothermal", "energy"),
                ai_disclosure=False,
            ),
            PlatformPostPreview(
                platform=Platform.INSTAGRAM,
                post_type=PostType.INSTAGRAM_REEL,
                text="Primary-source breakdown of deep geothermal energy.",
                ai_disclosure=False,
            ),
            PlatformPostPreview(
                platform=Platform.FACEBOOK,
                post_type=PostType.FACEBOOK_REEL,
                title="Why Deep Geothermal Wells Stay Hot",
                text="Primary-source breakdown of deep geothermal energy.",
                ai_disclosure=False,
            ),
            PlatformPostPreview(
                platform=Platform.THREADS,
                post_type=PostType.THREADS_VIDEO,
                text="Deep geothermal stays hot for decades.",
                ai_disclosure=False,
            ),
        ),
    )


# ---------------------------------------------------------------------------
# 1. Pure Boundary, Entry Points & SDK Conformance
# ---------------------------------------------------------------------------


def test_direct_publisher_plugin_pure_import_boundary() -> None:
    repo_root = Path(__file__).resolve().parents[2]
    plugin_src = repo_root / "plugins" / "publisher-direct" / "src" / "lumen_pub_direct"
    py_files = sorted(plugin_src.glob("*.py"))
    assert [f.name for f in py_files] == [
        "__init__.py",
        "facebook.py",
        "instagram.py",
        "oauth.py",
        "threads.py",
        "youtube.py",
    ]

    forbidden_modules = {
        "boto3",
        "botocore",
        "cryptography",
        "fastapi",
        "fastmcp",
        "lumen_social.app",
        "lumen_social.infra",
        "lumen_social.surfaces",
        "lumen_studio",
        "psycopg",
        "sqlalchemy",
        "structlog",
    }

    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    for forbidden in forbidden_modules:
                        assert alias.name != forbidden and not alias.name.startswith(
                            f"{forbidden}."
                        ), f"Forbidden import {alias.name!r} in {py_file.name}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                for forbidden in forbidden_modules:
                    assert node.module != forbidden and not node.module.startswith(
                        f"{forbidden}."
                    ), f"Forbidden import-from {node.module!r} in {py_file.name}"


def test_all_four_direct_publishers_conform_and_declare_entry_points() -> None:
    repo_root = Path(__file__).resolve().parents[2]
    pyproject = tomllib.loads(
        (repo_root / "plugins" / "publisher-direct" / "pyproject.toml").read_text(encoding="utf-8")
    )
    entry_points = pyproject["project"]["entry-points"]["lumen_social.plugins"]
    assert set(entry_points.keys()) == {
        "direct-youtube",
        "direct-instagram",
        "direct-facebook",
        "direct-threads",
    }

    plugins = [
        DirectYouTubePublisher(),
        DirectInstagramPublisher(),
        DirectFacebookPublisher(),
        DirectThreadsPublisher(),
    ]
    registry = PluginRegistry()
    for plugin in plugins:
        manifest = assert_publisher_plugin_conforms(plugin)
        assert plugin.backend() == PublisherBackend.DIRECT
        registry.register(plugin)
        assert manifest.plugin_id in entry_points

    assert [m.plugin_id for m in registry.list_by_kind(PluginKind.PUBLISHER)] == [
        "direct-facebook",
        "direct-instagram",
        "direct-threads",
        "direct-youtube",
    ]


# ---------------------------------------------------------------------------
# 2. OAuth Helpers (Google, Meta, Threads) over httpx.MockTransport
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_google_oauth_connect_exchange_refresh_and_personal_yt_block() -> None:
    start = build_google_connect_url(
        client_id="google-cid",
        redirect_uri="https://social.example/oauth/google/callback",
    )
    qs = parse_qs(urlsplit(start.authorization_url).query)
    assert qs["client_id"] == ["google-cid"]
    assert qs["code_challenge_method"] == ["S256"]
    assert qs["access_type"] == ["offline"]
    assert start.code_verifier is not None
    assert start.code_verifier.get_secret_value() not in repr(start)

    # 1. Valid brand channel succeeds.
    def _brand_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/token":
            return httpx.Response(
                200,
                json={
                    "access_token": "goog-access-ok",
                    "refresh_token": "goog-refresh-ok",
                    "expires_in": 3600,
                    "scope": "https://www.googleapis.com/auth/youtube.upload",
                },
            )
        if request.url.path == "/youtube/v3/channels":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "id": "UC_spacecount_01",
                            "snippet": {"title": "Spacecount", "customUrl": "@spacecount"},
                        }
                    ]
                },
            )
        return httpx.Response(404)

    connected = await exchange_google_code(
        client_id="google-cid",
        client_secret="google-secret-xyz",
        code="auth-code-1",
        redirect_uri="https://social.example/oauth/google/callback",
        code_verifier=start.code_verifier.get_secret_value(),
        expected_channel_id="UC_spacecount_01",
        transport=httpx.MockTransport(_brand_handler),
        now=datetime(2026, 12, 20, 12, 0, tzinfo=UTC),
    )
    assert connected.external_account_id == "UC_spacecount_01"
    assert connected.display_name == "Spacecount"
    assert connected.handle == "@spacecount"
    assert connected.tokens.access_token.get_secret_value() == "goog-access-ok"
    assert "goog-access-ok" not in repr(connected)
    assert "goog-refresh-ok" not in connected.model_dump_json()

    # 2. Personal "Gishant Singh" channel is hard-blocked on connect.
    def _personal_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/token":
            return httpx.Response(200, json={"access_token": "goog-personal-tok"})
        return httpx.Response(
            200,
            json={
                "items": [
                    {
                        "id": "UC_personal_999",
                        "snippet": {"title": "Gishant Singh", "customUrl": "@gishantsingh"},
                    }
                ]
            },
        )

    with pytest.raises(PersonalAccountBlockedError, match="Gishant Singh"):
        await exchange_google_code(
            client_id="google-cid",
            client_secret="google-secret-xyz",
            code="auth-code-personal",
            redirect_uri="https://social.example/oauth/google/callback",
            transport=httpx.MockTransport(_personal_handler),
        )

    # 3. Refresh succeeds and detects invalid_grant without leaking client_secret.
    def _refresh_ok(request: httpx.Request) -> httpx.Response:
        assert "refresh_token=goog-refresh-ok" in request.content.decode("utf-8")
        return httpx.Response(200, json={"access_token": "goog-access-v2", "expires_in": 3500})

    refreshed = await refresh_google_token(
        client_id="google-cid",
        client_secret="super-secret-google",
        refresh_token="goog-refresh-ok",
        transport=httpx.MockTransport(_refresh_ok),
    )
    assert refreshed.access_token.get_secret_value() == "goog-access-v2"

    def _refresh_revoked(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            400,
            text='{"error":"invalid_grant","detail":"secret=super-secret-google"}',
        )

    with pytest.raises(OAuthExchangeError) as exc_info:
        await refresh_google_token(
            client_id="google-cid",
            client_secret="super-secret-google",
            refresh_token="goog-refresh-revoked",
            transport=httpx.MockTransport(_refresh_revoked),
        )
    assert exc_info.value.needs_reauth is True
    assert "super-secret-google" not in str(exc_info.value)


@pytest.mark.asyncio
async def test_meta_and_threads_oauth_connect_exchange_and_refresh() -> None:
    meta_start = build_meta_connect_url(
        app_id="meta-app-1",
        redirect_uri="https://social.example/oauth/meta/callback",
    )
    assert "facebook.com/v26.0/dialog/oauth" in meta_start.authorization_url

    def _meta_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/oauth/access_token"):
            if request.url.params.get("grant_type") == "fb_exchange_token":
                return httpx.Response(
                    200,
                    json={"access_token": "meta-long-user-tok", "expires_in": 5184000},
                )
            return httpx.Response(200, json={"access_token": "meta-short-tok"})
        if request.url.path.endswith("/me/accounts"):
            if request.url.params.get("after") == "page2":
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            {
                                "id": "page_2",
                                "name": "Cardboard Cents",
                                "access_token": "page-tok-2",
                                "instagram_business_account": {
                                    "id": "ig_2",
                                    "username": "cardboardcents",
                                    "name": "Cardboard Cents",
                                },
                            }
                        ]
                    },
                )
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "page_1",
                            "name": "Pointstat",
                            "access_token": "page-tok-1",
                            "instagram_business_account": {
                                "id": "ig_1",
                                "username": "pointstat",
                                "name": "Pointstat",
                            },
                        }
                    ],
                    "paging": {"next": "https://graph.facebook.com/v26.0/me/accounts?after=page2"},
                },
            )
        return httpx.Response(404)

    meta_res = await exchange_meta_code(
        app_id="meta-app-1",
        app_secret="meta-secret-1",
        code="meta-code",
        redirect_uri="https://social.example/oauth/meta/callback",
        expected_page_id="page_2",
        expected_ig_user_id="ig_2",
        transport=httpx.MockTransport(_meta_handler),
    )
    assert len(meta_res.pages) == 2
    assert meta_res.selected_page is not None
    assert meta_res.selected_page.page_id == "page_2"
    assert meta_res.selected_page.ig_user_id == "ig_2"
    assert "page-tok-2" not in repr(meta_res)

    with pytest.raises(GateRejectedError, match="Expected linked Instagram"):
        await exchange_meta_code(
            app_id="meta-app-1",
            app_secret="meta-secret-1",
            code="meta-code",
            redirect_uri="https://social.example/oauth/meta/callback",
            expected_page_id="page_2",
            expected_ig_user_id="ig_wrong",
            transport=httpx.MockTransport(_meta_handler),
        )

    meta_refreshed = await refresh_meta_user_token(
        app_id="meta-app-1",
        app_secret="meta-secret-1",
        user_access_token="meta-long-user-tok",
        transport=httpx.MockTransport(_meta_handler),
    )
    assert meta_refreshed.access_token.get_secret_value() == "meta-long-user-tok"

    th_start = build_threads_connect_url(
        app_id="th-app-1",
        redirect_uri="https://social.example/oauth/threads/callback",
    )
    assert "threads.net/oauth/authorize" in th_start.authorization_url

    def _threads_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/oauth/access_token":
            assert "code=threads-code-clean" in request.content.decode("utf-8")
            return httpx.Response(200, json={"access_token": "th-short-tok"})
        if request.url.path == "/access_token":
            return httpx.Response(200, json={"access_token": "th-long-tok", "expires_in": 5184000})
        if request.url.path == "/v1.0/me":
            return httpx.Response(
                200, json={"id": "th_user_7", "username": "spacecount", "name": "Spacecount"}
            )
        if request.url.path == "/refresh_access_token":
            return httpx.Response(
                200, json={"access_token": "th-long-tok-v2", "expires_in": 5184000}
            )
        return httpx.Response(404)

    th_res = await exchange_threads_code(
        app_id="th-app-1",
        app_secret="th-secret-1",
        code="threads-code-clean#_",
        redirect_uri="https://social.example/oauth/threads/callback",
        expected_threads_user_id="th_user_7",
        transport=httpx.MockTransport(_threads_handler),
    )
    assert th_res.external_account_id == "th_user_7"
    assert th_res.handle == "@spacecount"

    th_refreshed = await refresh_threads_token(
        access_token="th-long-tok",
        transport=httpx.MockTransport(_threads_handler),
    )
    assert th_refreshed.access_token.get_secret_value() == "th-long-tok-v2"


# ---------------------------------------------------------------------------
# 3. YouTube Direct Publisher Tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_direct_youtube_publish_verify_edit_delete_reply_and_guardrails() -> None:
    calls: list[tuple[str, str]] = []
    deleted_videos: set[str] = set()
    fail_delete = False
    remote_channel_title = "Spacecount"
    remote_channel_id = "UC_spacecount_ok"
    refreshed_called = 0

    def _yt_handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, str(request.url)))
        if request.url.path == "/youtube/v3/channels":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "id": remote_channel_id,
                            "snippet": {
                                "title": remote_channel_title,
                                "customUrl": "@spacecount",
                            },
                        }
                    ]
                },
            )
        if request.url.path == "/upload/youtube/v3/videos" and request.method == "POST":
            body = json.loads(request.content.decode("utf-8"))
            assert body["status"]["privacyStatus"] == "private"
            assert body["status"]["containsSyntheticMedia"] is True
            assert body["status"]["selfDeclaredMadeForKids"] is False
            return httpx.Response(
                200,
                headers={"Location": "https://upload.youtube.example/session/abc"},
            )
        if request.url.host == "upload.youtube.example" and request.method == "PUT":
            return httpx.Response(200, json={"id": "yt_vid_101"})
        if request.url.path == "/upload/youtube/v3/thumbnails/set":
            return httpx.Response(200, json={"items": [{"default": {"url": "https://img/t.png"}}]})
        if request.url.path == "/youtube/v3/videos" and request.method == "GET":
            vid = request.url.params.get("id", "")
            if vid in deleted_videos:
                return httpx.Response(200, json={"items": []})
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "id": vid,
                            "snippet": {
                                "title": "How Satellites Orbit",
                                "description": "Data breakdown.",
                                "categoryId": "28",
                            },
                            "status": {
                                "privacyStatus": "private",
                                "publishAt": "2026-12-21T12:00:00Z",
                            },
                            "processingDetails": {"processingStatus": "succeeded"},
                        }
                    ]
                },
            )
        if request.url.path == "/youtube/v3/videos" and request.method == "PUT":
            return httpx.Response(
                200, json={"id": "yt_vid_101", "status": {"privacyStatus": "private"}}
            )
        if request.url.path == "/youtube/v3/videos" and request.method == "DELETE":
            if fail_delete:
                return httpx.Response(502, text="Upstream YouTube delete failure")
            deleted_videos.add(request.url.params.get("id", ""))
            return httpx.Response(204)
        if request.url.path == "/youtube/v3/comments" and request.method == "POST":
            return httpx.Response(200, json={"id": "yt_reply_55"})
        return httpx.Response(404)

    async def _refresh_cb(_platform: Platform, _creds: Any) -> OAuthTokenBundle:
        nonlocal refreshed_called
        refreshed_called += 1
        return OAuthTokenBundle(
            provider=Provider.GOOGLE,
            access_token=SecretStr("yt-refreshed-tok"),
        )

    plugin = DirectYouTubePublisher(
        transport=httpx.MockTransport(_yt_handler),
        refresh_callback=_refresh_cb,
    )

    scheduled_at = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)
    req = PublishRequest(
        delivery_id=uuid4(),
        slot_id=uuid4(),
        platform=Platform.YOUTUBE,
        post_type=PostType.YOUTUBE_SHORT,
        external_account_id="UC_spacecount_ok",
        idempotency_key="yt-del-1",
        title="How Satellites Orbit",
        text="Primary source orbital mechanics data.",
        tags=("space", "orbit"),
        scheduled_for=scheduled_at,
        ai_disclosure=True,
        made_for_kids=False,
        extra={"video_bytes": b"mp4-demo", "thumbnail_bytes": b"png-demo"},
    )
    # Expired token triggers injectable refresh_callback cleanly.
    expired_creds: dict[str, object] = {
        "access_token": "expired-tok",
        "expires_at": "2020-01-01T00:00:00+00:00",
        "channel_title": "Spacecount",
    }
    receipt = await plugin.publish_or_schedule(req, credentials=expired_creds)
    assert refreshed_called == 1
    assert receipt.state == DeliveryState.SCHEDULED
    assert receipt.remote_post_id == "yt_vid_101"
    assert receipt.remote_url == "https://www.youtube.com/shorts/yt_vid_101"
    assert receipt.ai_disclosure_sent is True

    active_creds: dict[str, object] = {
        "access_token": "yt-fresh-tok",
        "channel_title": "Spacecount",
    }
    status = await plugin.get_delivery_status(
        platform=Platform.YOUTUBE,
        remote_post_id="yt_vid_101",
        credentials=active_creds,
    )
    assert status["exists"] is True
    assert status["state"] == DeliveryState.SCHEDULED.value

    updated = await plugin.update_video(
        video_id="yt_vid_101",
        credentials=active_creds,
        title="Updated Orbital Title",
    )
    assert updated["id"] == "yt_vid_101"

    # Oversized text & AI attribution rejected on update_video (never truncated).
    with pytest.raises(TextLimitError):
        await plugin.update_video(
            video_id="yt_vid_101",
            credentials=active_creds,
            title="x" * 101,
        )
    with pytest.raises(GateRejectedError):
        await plugin.update_video(
            video_id="yt_vid_101",
            credentials=active_creds,
            description="Created with Gemini Pro",
        )

    # Human-approval gate on comment replies.
    with pytest.raises(GateRejectedError):
        await plugin.reply_to_comment(
            parent_comment_id="c1",
            text="Thanks for watching!",
            credentials=active_creds,
            human_approved=False,
        )
    with pytest.raises(TypeError, match="strict bool"):
        await plugin.reply_to_comment(
            parent_comment_id="c1",
            text="Thanks!",
            credentials=active_creds,
            human_approved=cast(Any, "true"),
        )
    with pytest.raises(GateRejectedError):
        await plugin.reply_to_comment(
            parent_comment_id="c1",
            text="Made with AI tools!",
            credentials=active_creds,
            human_approved=True,
        )
    reply_res = await plugin.reply_to_comment(
        parent_comment_id="c1",
        text="Great question — source is NASA NTRS.",
        credentials=active_creds,
        human_approved=True,
        approved_by_actor="operator-primary",
    )
    assert reply_res["id"] == "yt_reply_55"

    # Remote delete failure raises DeleteFailedError; clean delete transitions status to absent.
    fail_delete = True
    with pytest.raises(DeleteFailedError, match="HTTP 502"):
        await plugin.delete_remote(
            platform=Platform.YOUTUBE,
            remote_post_id="yt_vid_101",
            credentials=active_creds,
        )
    fail_delete = False
    del_receipt = await plugin.delete_remote(
        platform=Platform.YOUTUBE,
        remote_post_id="yt_vid_101",
        credentials=active_creds,
    )
    assert del_receipt.deleted is True
    gone = await plugin.get_delivery_status(
        platform=Platform.YOUTUBE,
        remote_post_id="yt_vid_101",
        credentials=active_creds,
    )
    assert gone["exists"] is False

    # Personal "Gishant Singh" YT hard-block on upload/edit/delete/reply (both local & remote!).
    personal_creds: dict[str, object] = {
        "access_token": "personal-tok",
        "channel_title": "Gishant Singh",
    }
    calls_before = len(calls)
    with pytest.raises(PersonalAccountBlockedError):
        await plugin.publish_or_schedule(req, credentials=personal_creds)
    with pytest.raises(PersonalAccountBlockedError):
        await plugin.update_video(video_id="yt_vid_101", credentials=personal_creds, title="No")
    with pytest.raises(PersonalAccountBlockedError):
        await plugin.delete_remote(
            platform=Platform.YOUTUBE, remote_post_id="yt_vid_101", credentials=personal_creds
        )
    with pytest.raises(PersonalAccountBlockedError):
        await plugin.reply_to_comment(
            parent_comment_id="c1",
            text="Hi",
            credentials=personal_creds,
            human_approved=True,
        )
    # Local guardrail blocked all 4 before sending a single HTTP call!
    assert len(calls) == calls_before

    # Even if credentials omit channel_title, rogue OAuth token owning "Gishant Singh" is blocked
    # BEFORE any upload POST hits the wire!
    remote_channel_title = "Gishant Singh"
    remote_channel_id = "UC_personal_rogue"
    calls.clear()
    with pytest.raises(PersonalAccountBlockedError, match="Gishant Singh"):
        await plugin.publish_or_schedule(req, credentials={"access_token": "rogue-tok"})
    assert len(calls) == 1
    assert "/youtube/v3/channels" in calls[0][1]


# ---------------------------------------------------------------------------
# 4. Instagram Direct Publisher Tests (R2 Transit, Zero URL Leaks, Delete Refusal)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_direct_instagram_publish_transit_zero_url_leak_and_delete_refusal() -> None:
    poll_count = 0
    error_mode = False
    secret_sig = "IG_ULTRA_SECRET_PRESIGN_SIG_777"
    secret_tok = "ig-secret-bearer-token-999"
    presigned_reel = (
        f"https://private-r2.example/bucket/reel.mp4"
        f"?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature={secret_sig}"
    )

    def _ig_handler(request: httpx.Request) -> httpx.Response:
        nonlocal poll_count
        if request.url.path.endswith("/ig_acct_1/media") and request.method == "POST":
            body = request.content.decode("utf-8")
            if error_mode:
                # Simulate Meta echoing back the presigned R2 URL & token in its 400 error body!
                return httpx.Response(
                    400,
                    text=(
                        f'{{"error":{{"message":"Failed to download {presigned_reel} '
                        f'access_token={secret_tok}","code":9004}}}}'
                    ),
                )
            assert "media_type=REELS" in body
            return httpx.Response(200, json={"id": "ig_container_42"})
        if request.url.path.endswith("/ig_container_42") and request.method == "GET":
            poll_count += 1
            code = "IN_PROGRESS" if poll_count == 1 else "FINISHED"
            return httpx.Response(200, json={"status_code": code})
        if request.url.path.endswith("/ig_acct_1/media_publish") and request.method == "POST":
            return httpx.Response(200, json={"id": "ig_media_900"})
        if request.url.path.endswith("/ig_media_900") and request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "id": "ig_media_900",
                    "permalink": "https://www.instagram.com/reel/abc/",
                    "media_type": "REELS",
                },
            )
        if request.url.path.endswith("/ig_media_missing") and request.method == "GET":
            return httpx.Response(
                400,
                json={
                    "error": {
                        "code": 100,
                        "message": "Unsupported get request. Object does not exist",
                    }
                },
            )
        if request.url.path.endswith("/ig_comment_1/replies") and request.method == "POST":
            return httpx.Response(200, json={"id": "ig_reply_88"})
        return httpx.Response(404)

    plugin = DirectInstagramPublisher(
        transport=httpx.MockTransport(_ig_handler),
        poll_interval_seconds=0.0,
    )
    creds: dict[str, object] = {"access_token": secret_tok}
    req = PublishRequest(
        delivery_id=uuid4(),
        slot_id=uuid4(),
        platform=Platform.INSTAGRAM,
        post_type=PostType.INSTAGRAM_REEL,
        external_account_id="ig_acct_1",
        idempotency_key="ig-del-1",
        text="Clean reel caption.",
        r2_keys=("transit/reel.mp4",),
        ai_disclosure=False,
    )
    receipt = await plugin.publish_or_schedule(
        req,
        credentials=creds,
        transit_urls={"transit/reel.mp4": presigned_reel},
    )
    assert receipt.state == DeliveryState.PUBLISHED
    assert receipt.remote_post_id == "ig_media_900"
    assert receipt.remote_container_id == "ig_container_42"
    assert poll_count == 2
    assert secret_sig not in repr(receipt)
    assert secret_sig not in receipt.model_dump_json()
    assert "private-r2.example" not in receipt.model_dump_json()

    status = await plugin.get_delivery_status(
        platform=Platform.INSTAGRAM,
        remote_post_id="ig_media_900",
        credentials=creds,
    )
    assert status["exists"] is True
    missing = await plugin.get_delivery_status(
        platform=Platform.INSTAGRAM,
        remote_post_id="ig_media_missing",
        credentials=creds,
    )
    assert missing["exists"] is False

    # Zero presigned URL or token leaks when Meta echoes them back in an API failure!
    error_mode = True
    with pytest.raises(DirectPublisherError) as err_info:
        await plugin.publish_or_schedule(
            req,
            credentials=creds,
            transit_urls={"transit/reel.mp4": presigned_reel},
        )
    err_text = str(err_info.value)
    assert secret_sig not in err_text
    assert secret_tok not in err_text
    assert "X-Amz-Signature" not in err_text
    assert "private-r2.example" not in err_text

    # Instagram MUST explicitly refuse remote post deletion with DeleteFailedError.
    with pytest.raises(DeleteFailedError, match="forbids programmatic deletion"):
        await plugin.delete_remote(
            platform=Platform.INSTAGRAM,
            remote_post_id="ig_media_900",
            credentials=creds,
        )

    # Oversized Instagram caption refused explicitly (never truncated).
    with pytest.raises(TextLimitError):
        PublishRequest(
            delivery_id=uuid4(),
            slot_id=uuid4(),
            platform=Platform.INSTAGRAM,
            post_type=PostType.INSTAGRAM_IMAGE,
            external_account_id="ig_acct_1",
            idempotency_key="ig-too-long",
            text="a" * 2201,
        )

    # Human-gated comment reply.
    with pytest.raises(GateRejectedError):
        await plugin.reply_to_comment(
            comment_id="ig_comment_1",
            message="Thank you!",
            credentials=creds,
            human_approved=False,
        )
    with pytest.raises(TypeError, match="strict bool"):
        await plugin.reply_to_comment(
            comment_id="ig_comment_1",
            message="Thank you!",
            credentials=creds,
            human_approved=cast(Any, 1),
        )
    ig_reply = await plugin.reply_to_comment(
        comment_id="ig_comment_1",
        message="Appreciate the feedback!",
        credentials=creds,
        human_approved=True,
    )
    assert ig_reply["id"] == "ig_reply_88"


# ---------------------------------------------------------------------------
# 5. Facebook Direct Publisher Tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_direct_facebook_publish_verify_delete_and_reply() -> None:
    deleted_posts: set[str] = set()
    delete_mode = "ok"

    def _fb_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/fb_page_1/video_reels") and request.method == "POST":
            body = request.content.decode("utf-8")
            if "upload_phase=start" in body:
                return httpx.Response(
                    200,
                    json={
                        "video_id": "fb_reel_77",
                        "upload_url": "https://rupload.facebook.example/reels/fb_reel_77",
                    },
                )
            assert "upload_phase=finish" in body
            assert "video_state=SCHEDULED" in body
            return httpx.Response(200, json={"success": True})
        if request.url.host == "rupload.facebook.example" and request.method == "POST":
            return httpx.Response(200, json={"success": True})
        if request.url.path.endswith("/fb_reel_77") and request.method == "GET":
            if "fb_reel_77" in deleted_posts:
                return httpx.Response(404)
            return httpx.Response(
                200,
                json={"id": "fb_reel_77", "published": False, "scheduled_publish_time": 1797854400},
            )
        if request.url.path.endswith("/fb_reel_77") and request.method == "DELETE":
            if delete_mode == "http_500":
                return httpx.Response(500, text="Meta internal error")
            if delete_mode == "false":
                return httpx.Response(200, json={"success": False})
            deleted_posts.add("fb_reel_77")
            return httpx.Response(200, json={"success": True})
        if request.url.path.endswith("/fb_comment_1/comments") and request.method == "POST":
            return httpx.Response(200, json={"id": "fb_reply_12"})
        return httpx.Response(404)

    plugin = DirectFacebookPublisher(transport=httpx.MockTransport(_fb_handler))
    creds: dict[str, object] = {"page_access_token": "fb-page-token-secret"}
    sched = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)
    req = PublishRequest(
        delivery_id=uuid4(),
        slot_id=uuid4(),
        platform=Platform.FACEBOOK,
        post_type=PostType.FACEBOOK_REEL,
        external_account_id="fb_page_1",
        idempotency_key="fb-del-1",
        title="Geothermal Breakdown",
        text="Full page reel caption.",
        scheduled_for=sched,
        extra={"video_bytes": b"fb-mp4-bytes"},
    )
    receipt = await plugin.publish_or_schedule(req, credentials=creds)
    assert receipt.state == DeliveryState.SCHEDULED
    assert receipt.remote_post_id == "fb_reel_77"

    status = await plugin.get_delivery_status(
        platform=Platform.FACEBOOK,
        remote_post_id="fb_reel_77",
        credentials=creds,
    )
    assert status["exists"] is True
    assert status["state"] == DeliveryState.SCHEDULED.value

    delete_mode = "http_500"
    with pytest.raises(DeleteFailedError, match="HTTP 500"):
        await plugin.delete_remote(
            platform=Platform.FACEBOOK,
            remote_post_id="fb_reel_77",
            credentials=creds,
        )
    delete_mode = "false"
    with pytest.raises(DeleteFailedError, match="success=false"):
        await plugin.delete_remote(
            platform=Platform.FACEBOOK,
            remote_post_id="fb_reel_77",
            credentials=creds,
        )
    delete_mode = "ok"
    del_receipt = await plugin.delete_remote(
        platform=Platform.FACEBOOK,
        remote_post_id="fb_reel_77",
        credentials=creds,
    )
    assert del_receipt.deleted is True
    gone = await plugin.get_delivery_status(
        platform=Platform.FACEBOOK,
        remote_post_id="fb_reel_77",
        credentials=creds,
    )
    assert gone["exists"] is False

    with pytest.raises(GateRejectedError):
        await plugin.reply_to_comment(
            comment_id="fb_comment_1",
            message="Thanks!",
            credentials=creds,
            human_approved=False,
        )
    fb_reply = await plugin.reply_to_comment(
        comment_id="fb_comment_1",
        message="Thanks for tuning in!",
        credentials=creds,
        human_approved=True,
    )
    assert fb_reply["id"] == "fb_reply_12"


# ---------------------------------------------------------------------------
# 6. Threads Direct Publisher Tests (Transit URL Scrubbing, 500-char Limit, Delete, Reply)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_direct_threads_publish_transit_scrub_delete_reply_and_limits() -> None:
    deleted_posts: set[str] = set()
    fail_container_with_url = False
    fail_delete = False
    secret_sig = "THREADS_SECRET_SIG_456"
    secret_tok = "th-secret-tok-123"
    presigned_img = (
        f"https://private-r2.example/bucket/slide.png"
        f"?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature={secret_sig}"
    )

    def _th_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1.0/th_user_1/threads" and request.method == "POST":
            if fail_container_with_url:
                return httpx.Response(
                    400,
                    text=(
                        f'{{"error":{{"message":"Bad media URL {presigned_img} '
                        f'token={secret_tok}"}}}}'
                    ),
                )
            return httpx.Response(200, json={"id": "th_container_11"})
        if request.url.path == "/v1.0/th_container_11" and request.method == "GET":
            return httpx.Response(200, json={"status": "FINISHED"})
        if request.url.path == "/v1.0/th_user_1/threads_publish" and request.method == "POST":
            return httpx.Response(200, json={"id": "th_post_505"})
        if request.url.path == "/v1.0/th_post_505" and request.method == "GET":
            if "th_post_505" in deleted_posts:
                return httpx.Response(404)
            return httpx.Response(
                200,
                json={
                    "id": "th_post_505",
                    "media_type": "IMAGE",
                    "permalink": "https://threads.net/@x/p/505",
                },
            )
        if request.url.path == "/v1.0/th_post_505" and request.method == "DELETE":
            if fail_delete:
                return httpx.Response(503, text="Threads delete unavailable")
            deleted_posts.add("th_post_505")
            return httpx.Response(200, json={"deleted": True})
        return httpx.Response(404)

    plugin = DirectThreadsPublisher(
        transport=httpx.MockTransport(_th_handler),
        poll_interval_seconds=0.0,
    )
    creds: dict[str, object] = {"access_token": secret_tok}
    req = PublishRequest(
        delivery_id=uuid4(),
        slot_id=uuid4(),
        platform=Platform.THREADS,
        post_type=PostType.THREADS_IMAGE,
        external_account_id="th_user_1",
        idempotency_key="th-del-1",
        text="Clean Threads note.",
        r2_keys=("transit/slide.png",),
        ai_disclosure=True,
    )
    receipt = await plugin.publish_or_schedule(
        req,
        credentials=creds,
        transit_urls={"transit/slide.png": presigned_img},
    )
    assert receipt.state == DeliveryState.PUBLISHED
    assert receipt.remote_post_id == "th_post_505"
    assert receipt.ai_disclosure_sent is True
    assert secret_sig not in receipt.model_dump_json()

    status = await plugin.get_delivery_status(
        platform=Platform.THREADS,
        remote_post_id="th_post_505",
        credentials=creds,
    )
    assert status["exists"] is True

    # Zero presigned URL leaks when Threads API echoes the presigned URL in an error.
    fail_container_with_url = True
    with pytest.raises(DirectPublisherError) as err_info:
        await plugin.publish_or_schedule(
            req,
            credentials=creds,
            transit_urls={"transit/slide.png": presigned_img},
        )
    assert secret_sig not in str(err_info.value)
    assert secret_tok not in str(err_info.value)
    assert "private-r2.example" not in str(err_info.value)
    fail_container_with_url = False

    # Oversized text > 500 chars refused explicitly (never silently truncated).
    with pytest.raises(TextLimitError):
        PublishRequest(
            delivery_id=uuid4(),
            slot_id=uuid4(),
            platform=Platform.THREADS,
            post_type=PostType.THREADS_TEXT,
            external_account_id="th_user_1",
            idempotency_key="th-oversize",
            text="z" * 501,
        )
    # Bypassed PublishRequest via model_construct also refused inside plugin!
    bypassed = PublishRequest.model_construct(
        delivery_id=uuid4(),
        slot_id=uuid4(),
        platform=Platform.THREADS,
        post_type=PostType.THREADS_TEXT,
        external_account_id="th_user_1",
        idempotency_key="th-bypass",
        title="",
        text="z" * 501,
        tags=(),
        media_uris=(),
        r2_keys=(),
        scheduled_for=None,
        ai_disclosure=False,
        made_for_kids=False,
        draft_mode=False,
        extra={},
    )
    with pytest.raises(TextLimitError):
        await plugin.publish_or_schedule(bypassed, credentials=creds)

    # Human-gated Threads reply + delete failure / success.
    with pytest.raises(GateRejectedError):
        await plugin.reply_to_comment(
            threads_user_id="th_user_1",
            reply_to_id="th_post_505",
            text="Reply text",
            credentials=creds,
            human_approved=False,
        )
    reply_out = await plugin.reply_to_comment(
        threads_user_id="th_user_1",
        reply_to_id="th_post_505",
        text="Source link in profile!",
        credentials=creds,
        human_approved=True,
    )
    assert reply_out["id"] == "th_post_505"

    fail_delete = True
    with pytest.raises(DeleteFailedError, match="HTTP 503"):
        await plugin.delete_remote(
            platform=Platform.THREADS,
            remote_post_id="th_post_505",
            credentials=creds,
        )
    fail_delete = False
    del_receipt = await plugin.delete_remote(
        platform=Platform.THREADS,
        remote_post_id="th_post_505",
        credentials=creds,
    )
    assert del_receipt.deleted is True
    gone = await plugin.get_delivery_status(
        platform=Platform.THREADS,
        remote_post_id="th_post_505",
        credentials=creds,
    )
    assert gone["exists"] is False


# ---------------------------------------------------------------------------
# 7. PG19 SocialCommandBus + ReactiveDispatchWorker Smoke Using Real Direct Plugins
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_pg19_command_bus_and_reactive_dispatch_smoke_with_direct_publishers(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging("INFO")
    _engine, sessionmaker = pg_db
    cipher = TokenCipher(pg_settings.fernet_key)
    bus = SocialCommandBus(sessionmaker, cipher=cipher)
    human = _human_actor()
    agent = _agent_actor()

    sig_marker = "NEVER_LEAK_DIRECT_PG19_SIG_888"
    mock_s3 = _MockR2S3(sig_marker=sig_marker)
    r2_store = R2TransitStore(
        bucket="lumen-direct-smoke",
        s3_client=mock_s3,
        default_ttl_seconds=300,
    )

    yt_deleted: set[str] = set()

    def _unified_direct_handler(request: httpx.Request) -> httpx.Response:
        # Staged R2 media download for YouTube & Facebook direct uploads.
        if request.url.host == "private-r2-direct.example" and request.method == "GET":
            return httpx.Response(200, content=b"\x00\x00\x00\x18ftypmp42direct-smoke")

        # YouTube Data API v3
        if request.url.path == "/youtube/v3/channels":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "id": "UC_direct_smoke_ok",
                            "snippet": {"title": "Spacecount", "customUrl": "@spacecount"},
                        }
                    ]
                },
            )
        if request.url.path == "/upload/youtube/v3/videos" and request.method == "POST":
            return httpx.Response(
                200,
                headers={"Location": "https://upload.youtube.example/session/smoke-1"},
            )
        if request.url.host == "upload.youtube.example" and request.method == "PUT":
            return httpx.Response(200, json={"id": "yt_smoke_1"})
        if request.url.path == "/youtube/v3/videos" and request.method == "DELETE":
            yt_deleted.add(request.url.params.get("id", ""))
            return httpx.Response(204)
        if request.url.path == "/youtube/v3/videos" and request.method == "GET":
            vid = request.url.params.get("id", "")
            if vid in yt_deleted:
                return httpx.Response(200, json={"items": []})
            return httpx.Response(
                200,
                json={"items": [{"id": vid, "status": {"privacyStatus": "private"}}]},
            )

        # Instagram Graph API
        if request.url.path.endswith("/ig_smoke_acct/media") and request.method == "POST":
            return httpx.Response(200, json={"id": "ig_smoke_container_1"})
        if request.url.path.endswith("/ig_smoke_container_1") and request.method == "GET":
            return httpx.Response(200, json={"status_code": "FINISHED"})
        if request.url.path.endswith("/ig_smoke_acct/media_publish") and request.method == "POST":
            return httpx.Response(200, json={"id": "ig_smoke_media_1"})

        # Facebook Pages Graph API
        if request.url.path.endswith("/fb_smoke_page/video_reels") and request.method == "POST":
            body = request.content.decode("utf-8")
            if "upload_phase=start" in body:
                return httpx.Response(
                    200,
                    json={
                        "video_id": "fb_smoke_reel_1",
                        "upload_url": "https://rupload.facebook.example/smoke/fb_smoke_reel_1",
                    },
                )
            return httpx.Response(200, json={"success": True})
        if request.url.host == "rupload.facebook.example" and request.method == "POST":
            return httpx.Response(200, json={"success": True})

        # Threads API
        if request.url.path == "/v1.0/th_smoke_user/threads" and request.method == "POST":
            return httpx.Response(200, json={"id": "th_smoke_container_1"})
        if request.url.path == "/v1.0/th_smoke_container_1" and request.method == "GET":
            return httpx.Response(200, json={"status": "FINISHED"})
        if request.url.path == "/v1.0/th_smoke_user/threads_publish" and request.method == "POST":
            return httpx.Response(200, json={"id": "th_smoke_post_1"})

        return httpx.Response(404)

    transport = httpx.MockTransport(_unified_direct_handler)
    registry = PluginRegistry()
    registry.register(DirectYouTubePublisher(transport=transport))
    registry.register(DirectInstagramPublisher(transport=transport, poll_interval_seconds=0.0))
    registry.register(DirectFacebookPublisher(transport=transport))
    registry.register(DirectThreadsPublisher(transport=transport, poll_interval_seconds=0.0))

    worker = ReactiveDispatchWorker(
        sessionmaker,
        registry=registry,
        cipher=cipher,
        transit_store=r2_store,
    )

    fixed_now = datetime(2026, 12, 23, 15, 0, tzinfo=UTC)
    clip_path = tmp_path / "geothermal_short.mp4"
    clip_path.write_bytes(b"\x00\x00\x00\x18ftypmp42direct-smoke")

    channel = await bus.create_channel(
        agent,
        CreateChannelCmd(
            slug="spacecount-direct",
            display_name="Spacecount",
            publisher_backend=PublisherBackend.DIRECT,
            draft_mode=False,
        ),
    )
    await bus.approve_launch(human, ApproveChannelLaunchCmd(channel_id=channel.id, approved=True))

    await bus.link_social_account(
        human,
        channel_id=channel.id,
        platform=Platform.YOUTUBE,
        provider=Provider.GOOGLE,
        external_account_id="UC_direct_smoke_ok",
        display_name="Spacecount",
        oauth_app_key="google-direct-smoke",
        credentials={"access_token": "yt-smoke-token"},
    )
    await bus.link_social_account(
        human,
        channel_id=channel.id,
        platform=Platform.INSTAGRAM,
        provider=Provider.META,
        external_account_id="ig_smoke_acct",
        display_name="Spacecount IG",
        oauth_app_key="meta-direct-smoke",
        credentials={"access_token": "ig-smoke-token"},
    )
    await bus.link_social_account(
        human,
        channel_id=channel.id,
        platform=Platform.FACEBOOK,
        provider=Provider.META,
        external_account_id="fb_smoke_page",
        display_name="Spacecount FB",
        oauth_app_key="meta-direct-smoke",
        credentials={"page_access_token": "fb-smoke-token"},
    )
    await bus.link_social_account(
        human,
        channel_id=channel.id,
        platform=Platform.THREADS,
        provider=Provider.THREADS,
        external_account_id="th_smoke_user",
        display_name="Spacecount Threads",
        oauth_app_key="threads-direct-smoke",
        credentials={"access_token": "th-smoke-token"},
    )

    slot = await bus.open_slot(
        agent,
        CreateSlotCmd(
            channel_id=channel.id,
            slot_key="slot-direct-smoke-1",
            scheduled_for=fixed_now + timedelta(hours=10),
            target_platforms=[
                Platform.YOUTUBE,
                Platform.INSTAGRAM,
                Platform.FACEBOOK,
                Platform.THREADS,
            ],
        ),
    )
    async with sessionmaker() as session, session.begin():
        slot_row = await session.get(SlotRow, slot.id)
        assert slot_row is not None
        slot_row.metadata_json = {"local_media_paths": [str(clip_path)]}

    order = await bus.commission_slot(
        agent,
        CommissionSlotCmd(slot_id=slot.id, idempotency_key="comm-direct-smoke-1"),
    )
    review = await bus.receive_commission_delivery(
        agent,
        commission_order_id=order.id,
        card=_make_multi_platform_card(
            slot_id=slot.id,
            commission_order_id=order.id,
            channel_slug=channel.slug,
            scheduled_for=slot.scheduled_for,
        ),
    )
    await bus.approve_dailies(
        human,
        SubmitDailiesDecisionCmd(
            dailies_review_id=review.id,
            decision=DailiesDecision.APPROVED,
            approve_first_five=True,
        ),
    )

    outcomes = await worker.drain_outbox(now=fixed_now)
    dispatched = {o.platform: o for o in outcomes if o.status == DispatchStatus.DISPATCHED}
    assert set(dispatched.keys()) == {
        Platform.YOUTUBE,
        Platform.INSTAGRAM,
        Platform.FACEBOOK,
        Platform.THREADS,
    }
    assert dispatched[Platform.YOUTUBE].remote_post_id == "yt_smoke_1"
    assert dispatched[Platform.INSTAGRAM].remote_post_id == "ig_smoke_media_1"
    assert dispatched[Platform.FACEBOOK].remote_post_id == "fb_smoke_reel_1"
    assert dispatched[Platform.THREADS].remote_post_id == "th_smoke_post_1"

    # All R2 transit objects cleaned up immediately after dispatch & PT quotas debited.
    async with sessionmaker() as session:
        transit_rows = list((await session.execute(select(R2TransitObjectRow))).scalars().all())
        assert len(transit_rows) == 4
        assert all(row.deleted_at is not None for row in transit_rows)
        assert all(r2_store.object_exists(row.r2_key) is False for row in transit_rows)

        pt_day = current_pt_date(fixed_now)
        quota_rows = list(
            (
                await session.execute(
                    select(QuotaBucketRow).where(QuotaBucketRow.bucket_date_pt == pt_day)
                )
            )
            .scalars()
            .all()
        )
        quotas = {(row.oauth_app_key, row.bucket_name): row.used_count for row in quota_rows}
        assert quotas[("google-direct-smoke", "yt_uploads")] == 1
        assert quotas[("google-direct-smoke", "yt_units")] == 1600
        assert quotas[("meta-direct-smoke", "ig_publish")] == 1
        assert quotas[("threads-direct-smoke", "threads_publish")] == 1

    # Atomic recall on YouTube succeeds with verified 0 live duplicates; slot moves to REWORKING.
    yt_deliv_id = dispatched[Platform.YOUTUBE].delivery_id
    assert yt_deliv_id is not None
    recalled = await worker.execute_atomic_recall(
        yt_deliv_id,
        reason="adjust thumbnail contrast",
        delete_remote=True,
        now=fixed_now,
    )
    assert recalled.verified_zero_duplicates is True
    assert recalled.remote_absent is True

    async with sessionmaker() as session:
        refreshed_slot = await session.get(SlotRow, slot.id)
        assert refreshed_slot is not None
        assert refreshed_slot.hold_state == SlotHoldState.REWORKING.value

    # Atomic recall on Instagram MUST fail loud with DeleteFailedError and block further dispatch!
    ig_deliv_id = dispatched[Platform.INSTAGRAM].delivery_id
    assert ig_deliv_id is not None
    with pytest.raises(DeleteFailedError, match="forbids programmatic deletion"):
        await worker.execute_atomic_recall(
            ig_deliv_id,
            reason="cannot delete on IG API",
            delete_remote=True,
            now=fixed_now,
        )
    blocked = await worker.dispatch_delivery(ig_deliv_id, now=fixed_now)
    assert blocked.status == DispatchStatus.BLOCKED_DELETE_FAILED

    # Audit PG19 rows and structlog output: ZERO presigned URLs or tokens anywhere!
    async with sessionmaker() as session:
        all_deliveries = list((await session.execute(select(DeliveryRow))).scalars().all())
        all_events = list((await session.execute(select(EventRow))).scalars().all())
        for d in all_deliveries:
            assert sig_marker not in (d.last_error or "")
            assert "private-r2-direct.example" not in (d.last_error or "")
        for ev in all_events:
            dumped = json.dumps(ev.payload_json)
            assert sig_marker not in dumped
            assert "private-r2-direct.example" not in dumped

    logs_out = capsys.readouterr().out
    assert sig_marker not in logs_out
    assert "X-Amz-Signature" not in logs_out
    assert "private-r2-direct.example" not in logs_out
