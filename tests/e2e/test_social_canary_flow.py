"""End-to-end PG19 + ASGI + FastMCP + ReactiveDispatchWorker + real plugins canary flow."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs
from uuid import UUID, uuid4

import httpx
import pytest
from botocore.exceptions import ClientError
from httpx import ASGITransport, AsyncClient
from lumen_provider_studio import (
    ORDER_REWORK_PATH,
    ORDERS_PATH,
    LumenStudioClientPlugin,
)
from lumen_pub_direct import DirectInstagramPublisher, DirectYouTubePublisher
from lumen_pub_postsyncer import PostSyncerPublisherPlugin
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from lumen_social.domain.publishing import current_pt_date
from lumen_social.domain.types import (
    AccountStatus,
    CommentReplyStatus,
    DeliveryState,
    GateRejectedError,
    HumanGateScope,
    Platform,
    PostType,
    PublisherBackend,
    SlotHoldState,
)
from lumen_social.infra.auth.tokens import TokenService
from lumen_social.infra.config import Settings
from lumen_social.infra.db.models import (
    ChannelRow,
    DailiesReviewRow,
    DeliveryRow,
    EventRow,
    QuotaBucketRow,
    R2TransitObjectRow,
    SlotRow,
    SocialAccountRow,
)
from lumen_social.infra.dispatch import (
    DispatchOutcome,
    DispatchStatus,
    ReactiveDispatchWorker,
)
from lumen_social.infra.logging import configure_logging
from lumen_social.infra.transit import R2TransitStore
from lumen_social.sdk import (
    PluginRegistry,
    assert_publisher_plugin_conforms,
    assert_studio_provider_plugin_conforms,
    canonical_json,
    sign_webhook_payload,
)
from lumen_social.surfaces.api.main import create_app

HUMAN_GATE_TOOLS = frozenset(
    {
        "approve_launch",
        "approve_first_five",
        "approve_dailies",
        "approve_comment_reply",
    }
)

STUDIO_AUTH_TOKEN = "studio-canary-bearer-token-secret"
POSTSYNCER_API_TOKEN = "ps-canary-secret-token"
DIRECT_YT_ACCESS_TOKEN = "yt-direct-canary-access-secret"
DIRECT_IG_ACCESS_TOKEN = "ig-direct-canary-access-secret"
R2_SIG_MARKER = "CANARY_R2_PRESIGNED_SIG_SECRET_7741"
R2_HOST = "private-r2-canary.example"
SAMPLE_MP4_BYTES = b"\x00\x00\x00\x18ftypmp42canary-v2-payload"


def _mcp_headers(token: str) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json, text/event-stream",
        "Content-Type": "application/json",
    }


async def _mcp_list_tools(client: AsyncClient, *, token: str, req_id: int) -> set[str]:
    init_res = await client.post(
        "/mcp/",
        headers=_mcp_headers(token),
        json={
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "canary-mcp-client", "version": "1.0"},
            },
        },
    )
    assert init_res.status_code == 200, init_res.text

    list_res = await client.post(
        "/mcp/",
        headers=_mcp_headers(token),
        json={"jsonrpc": "2.0", "id": req_id + 1, "method": "tools/list", "params": {}},
    )
    assert list_res.status_code == 200, list_res.text
    return {str(tool["name"]) for tool in list_res.json()["result"]["tools"]}


async def _mcp_call_tool(
    client: AsyncClient,
    *,
    token: str,
    req_id: int,
    name: str,
    arguments: Mapping[str, object],
) -> httpx.Response:
    return await client.post(
        "/mcp/",
        headers=_mcp_headers(token),
        json={
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        },
    )


def _assert_mcp_call_denied(resp: httpx.Response, *, tool_name: str) -> None:
    body = resp.json()
    assert (
        resp.status_code >= 400 or "error" in body or bool(body.get("result", {}).get("isError"))
    ), f"Non-human unexpectedly succeeded calling MCP tool {tool_name!r}: {body}"


def _build_delivered_webhook_bytes(
    *,
    external_ref: str,
    deliverable_version: int,
    digest_sha256: str,
    title: str,
    caption: str,
    idempotency_key: str,
) -> bytes:
    envelope: dict[str, object] = {
        "event_type": "order.delivered",
        "idempotency_key": idempotency_key,
        "payload": {
            "external_ref": external_ref,
            "deliverable_version": deliverable_version,
            "content_digest_sha256": digest_sha256,
            "deliverable": {
                "title": title,
                "caption": caption,
                "assets": [
                    {
                        "slot_role": "video",
                        "sha256": digest_sha256,
                        "mime_type": "video/mp4",
                    }
                ],
            },
            "platform_targets": [
                {
                    "platform": Platform.YOUTUBE.value,
                    "post_type": PostType.YOUTUBE_SHORT.value,
                    "title": title,
                    "text": caption,
                    "tags": ["geothermal", "energy"],
                    "ai_disclosure": False,
                },
                {
                    "platform": Platform.INSTAGRAM.value,
                    "post_type": PostType.INSTAGRAM_REEL.value,
                    "title": "",
                    "text": caption,
                    "tags": ["geothermal", "energy"],
                    "ai_disclosure": False,
                },
            ],
            "cost_receipt": {"total_usd": "0.025"},
        },
    }
    return canonical_json(envelope)


class _MockStudioServer:
    """Deterministic in-memory mock for Lumen Studio Commission Contract v1 HTTP endpoints."""

    def __init__(self) -> None:
        self.studio_order_id = str(uuid4())
        self.submitted_orders: list[dict[str, Any]] = []
        self.rework_requests: list[dict[str, Any]] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        if request.headers.get("Authorization") != f"Bearer {STUDIO_AUTH_TOKEN}":
            return httpx.Response(401, json={"error": "unauthorized"})

        if request.method == "POST" and request.url.path == ORDERS_PATH:
            body = json.loads(request.content.decode("utf-8"))
            self.submitted_orders.append(body)
            return httpx.Response(
                201,
                json={
                    "id": self.studio_order_id,
                    "idempotency_key": body["idempotency_key"],
                    "client_id": body["client_id"],
                    "external_ref": body["external_ref"],
                    "priority": body["priority"],
                    "status": "running",
                    "active_deliverable_id": None,
                    "spend_approved_by_actor": None,
                },
            )

        rework_path = ORDER_REWORK_PATH.format(order_id=self.studio_order_id)
        if request.method == "POST" and request.url.path == rework_path:
            body = json.loads(request.content.decode("utf-8"))
            self.rework_requests.append(body)
            return httpx.Response(
                200,
                json={
                    "order_id": self.studio_order_id,
                    "rewound_task_ids": [str(uuid4())],
                    "target_step_key": body["target_step_key"],
                },
            )

        return httpx.Response(404, json={"error": f"unhandled {request.method} {request.url.path}"})


class _MockPostSyncerServer:
    """Deterministic in-memory mock for PostSyncerPublisherPlugin HTTP endpoints."""

    def __init__(self) -> None:
        self.next_post_id = 2000
        self.posts: dict[int, dict[str, Any]] = {}
        self.fail_delete = False
        self.calls: list[tuple[str, str]] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/api/v1")
        self.calls.append((request.method, path))

        if request.headers.get("Authorization") != f"Bearer {POSTSYNCER_API_TOKEN}":
            return httpx.Response(401, json={"error": "unauthorized"})

        if request.method == "POST" and path == "/posts":
            body = json.loads(request.content.decode("utf-8"))
            self.next_post_id += 1
            pid = self.next_post_id
            status = "DRAFT" if body.get("schedule_type") == "draft" else "SCHEDULED"
            platform = body["accounts"][0]["platform"]
            post_obj = {
                "id": pid,
                "status": status,
                "workspace_id": body["workspace_id"],
                "schedule_for": body.get("schedule_for"),
                "platforms": [
                    {
                        "platform": platform,
                        "status": status,
                        "post_url": f"https://postsyncer.example/p/{pid}",
                    }
                ],
            }
            self.posts[pid] = post_obj
            return httpx.Response(201, json={"data": post_obj})

        if request.method == "GET" and path.startswith("/posts/"):
            pid = int(path.removeprefix("/posts/"))
            post = self.posts.get(pid)
            if post is None:
                return httpx.Response(404, json={"error": "not found"})
            return httpx.Response(200, json={"data": post})

        if request.method == "DELETE" and path.startswith("/posts/"):
            pid = int(path.removeprefix("/posts/"))
            if self.fail_delete:
                return httpx.Response(500, json={"error": "upstream postsyncer delete failure"})
            self.posts.pop(pid, None)
            return httpx.Response(200, json={"deleted": True})

        return httpx.Response(404, json={"error": f"unhandled {request.method} {path}"})


class _MockDirectPlatformServer:
    """Deterministic mock for DirectYouTubePublisher, DirectInstagramPublisher, and R2 GET."""

    def __init__(self) -> None:
        self.seen_r2_urls: list[str] = []
        self.posted_replies: list[dict[str, str]] = []
        self.youtube_uploads: int = 0
        self.instagram_publishes: int = 0

    def handler(self, request: httpx.Request) -> httpx.Response:
        # Staged R2 GET fetch performed by DirectYouTubePublisher.
        if request.url.host == R2_HOST and request.method == "GET":
            self.seen_r2_urls.append(str(request.url))
            return httpx.Response(
                200,
                content=SAMPLE_MP4_BYTES,
                headers={"Content-Type": "video/mp4"},
            )

        # YouTube Data API v3
        if request.url.path == "/youtube/v3/channels" and request.method == "GET":
            if request.headers.get("Authorization") != f"Bearer {DIRECT_YT_ACCESS_TOKEN}":
                return httpx.Response(401, json={"error": "unauthorized"})
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "id": "UC_canary_direct_ok",
                            "snippet": {
                                "title": "Canary Data",
                                "customUrl": "@canarydata",
                            },
                        }
                    ]
                },
            )

        if request.url.path == "/upload/youtube/v3/videos" and request.method == "POST":
            return httpx.Response(
                200,
                headers={"Location": "https://upload.youtube.example/session/canary-v2"},
            )

        if request.url.host == "upload.youtube.example" and request.method == "PUT":
            assert request.content == SAMPLE_MP4_BYTES
            self.youtube_uploads += 1
            return httpx.Response(200, json={"id": "yt_direct_v2_001"})

        if request.url.path == "/youtube/v3/comments" and request.method == "POST":
            if request.headers.get("Authorization") != f"Bearer {DIRECT_YT_ACCESS_TOKEN}":
                return httpx.Response(401, json={"error": "unauthorized"})
            payload = json.loads(request.content.decode("utf-8"))
            snippet = payload["snippet"]
            self.posted_replies.append(
                {
                    "parentId": str(snippet["parentId"]),
                    "textOriginal": str(snippet["textOriginal"]),
                }
            )
            return httpx.Response(200, json={"id": "yt_reply_canary_001", "snippet": snippet})

        # Instagram Graph API v26.0
        if request.url.path.endswith("/ig_canary_acct_01/media") and request.method == "POST":
            form = parse_qs(request.content.decode("utf-8"))
            assert form.get("access_token") == [DIRECT_IG_ACCESS_TOKEN]
            assert form.get("media_type") == ["REELS"]
            video_urls = form.get("video_url", [])
            assert len(video_urls) == 1
            self.seen_r2_urls.append(video_urls[0])
            return httpx.Response(200, json={"id": "ig_container_v2_001"})

        if request.url.path.endswith("/ig_container_v2_001") and request.method == "GET":
            return httpx.Response(200, json={"status_code": "FINISHED"})

        if (
            request.url.path.endswith("/ig_canary_acct_01/media_publish")
            and request.method == "POST"
        ):
            form = parse_qs(request.content.decode("utf-8"))
            assert form.get("creation_id") == ["ig_container_v2_001"]
            self.instagram_publishes += 1
            return httpx.Response(200, json={"id": "ig_direct_v2_001"})

        return httpx.Response(404, json={"error": f"unhandled {request.method} {request.url}"})


class _MockR2S3:
    """In-memory S3 fake backing R2TransitStore with a trackable presigned signature marker."""

    def __init__(self, *, sig_marker: str = R2_SIG_MARKER) -> None:
        self.sig_marker = sig_marker
        self.objects: dict[tuple[str, str], bytes] = {}
        self.uploaded_keys: list[str] = []
        self.deleted_keys: list[str] = []

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        key = str(kwargs["Key"])
        self.objects[(str(kwargs["Bucket"]), key)] = bytes(kwargs["Body"])
        self.uploaded_keys.append(key)
        return {"ETag": "canary-etag"}

    def delete_object(self, **kwargs: Any) -> dict[str, Any]:
        key = str(kwargs["Key"])
        self.objects.pop((str(kwargs["Bucket"]), key), None)
        self.deleted_keys.append(key)
        return {"DeleteMarker": True}

    def head_object(self, **kwargs: Any) -> dict[str, Any]:
        bucket_key = (str(kwargs["Bucket"]), str(kwargs["Key"]))
        if bucket_key not in self.objects:
            raise ClientError(
                {
                    "Error": {"Code": "404", "Message": "Not Found"},
                    "ResponseMetadata": {"HTTPStatusCode": 404},
                },
                "HeadObject",
            )
        return {"ContentLength": len(self.objects[bucket_key])}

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
            f"https://{R2_HOST}/{bucket}/{key}"
            f"?X-Amz-Algorithm=AWS4-HMAC-SHA256"
            f"&X-Amz-Credential=AKIA_CANARY_TEST"
            f"&X-Amz-Signature={self.sig_marker}"
            f"&X-Amz-Expires={ExpiresIn}"
        )


@pytest.mark.asyncio
async def test_social_canary_end_to_end_lifecycle(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Prove all 8 Lumen Social canary stages across PG19, ASGI, MCP, Worker, and real plugins."""
    _ = pg_db
    configure_logging("INFO")

    # Deterministic explicit UTC timestamps (zero wall-clock / sleep dependencies).
    t0 = datetime(2026, 12, 23, 15, 0, tzinfo=UTC)
    expired_slot_at = t0 + timedelta(hours=2)  # inside T-6h cutoff -> released while OPEN
    primary_slot_at = t0 + timedelta(hours=4)  # inside T-6h cutoff -> shielded once commissioned

    webhook_secret = pg_settings.webhook_secret.get_secret_value()
    tokens = TokenService(pg_settings.jwt_secret)
    human_token = tokens.issue_human_token(
        "operator-primary",
        scopes=[s.value for s in HumanGateScope]
        + [
            "channels:write",
            "channels:read",
            "accounts:write",
            "slots:write",
            "deliveries:write",
            "comments:write",
            "analytics:read",
        ],
    )
    agent_token = tokens.issue_agent_token(
        "planner-agent",
        scopes=[
            "channels:write",
            "channels:read",
            "slots:write",
            "commissions:write",
            "deliveries:write",
            "comments:write",
        ],
    )
    service_token = tokens.issue_service_token(
        "sweeper-service",
        scopes=["slots:sweep", "quota:write"],
    )

    # Wire real workspace plugins over deterministic mock HTTP/S3 transports.
    studio_server = _MockStudioServer()
    studio_plugin = LumenStudioClientPlugin(
        studio_url="http://studio.internal:8796",
        auth_token=STUDIO_AUTH_TOKEN,
        signing_secret=webhook_secret,
        webhook_url="https://social.example/api/v1/commissions/webhooks",
        transport=httpx.MockTransport(studio_server.handler),
    )
    assert_studio_provider_plugin_conforms(studio_plugin, secret=webhook_secret)

    ps_server = _MockPostSyncerServer()
    postsyncer_plugin = PostSyncerPublisherPlugin(
        transport=httpx.MockTransport(ps_server.handler),
        workspace_id=42,
    )
    assert_publisher_plugin_conforms(postsyncer_plugin)

    direct_server = _MockDirectPlatformServer()
    direct_transport = httpx.MockTransport(direct_server.handler)
    direct_yt_plugin = DirectYouTubePublisher(
        transport=direct_transport,
        verify_remote_identity=True,
    )
    direct_ig_plugin = DirectInstagramPublisher(
        transport=direct_transport,
        poll_interval_seconds=0.0,
    )
    assert_publisher_plugin_conforms(direct_yt_plugin)
    assert_publisher_plugin_conforms(direct_ig_plugin)

    mock_s3 = _MockR2S3(sig_marker=R2_SIG_MARKER)
    r2_store = R2TransitStore(
        bucket="lumen-canary-transit",
        s3_client=mock_s3,
        default_ttl_seconds=300,
    )

    registry = PluginRegistry()
    registry.register(studio_plugin)
    registry.register(postsyncer_plugin)
    registry.register(direct_yt_plugin)
    registry.register(direct_ig_plugin)

    app = create_app(pg_settings)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        sessionmaker: async_sessionmaker[AsyncSession] = app.state.sessionmaker
        cipher = app.state.cipher

        # =====================================================================
        # Stage 1: Personal "Gishant Singh" YT rejected (403) -> valid Fernet
        # encrypted account links succeed (zero plaintext creds in DB/responses)
        # =====================================================================
        ch_res = await client.post(
            "/api/v1/channels",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={
                "slug": "canary-data",
                "display_name": "Canary Data",
                "niche": "data-explainers",
                "publisher_backend": PublisherBackend.POSTSYNCER.value,
                "draft_mode": False,
            },
        )
        assert ch_res.status_code == 201, ch_res.text
        channel_id = str(ch_res.json()["id"])
        assert ch_res.json()["lifecycle_state"] == "incubating"
        assert ch_res.json()["publisher_backend"] == PublisherBackend.POSTSYNCER.value
        assert ch_res.json()["draft_mode"] is False

        blocked_yt = await client.post(
            "/api/v1/accounts/link",
            headers={"Authorization": f"Bearer {human_token}"},
            json={
                "channel_id": channel_id,
                "platform": Platform.YOUTUBE.value,
                "provider": "google",
                "external_account_id": "UC_personal_blocked_canary",
                "display_name": "Gishant Singh",
                "credentials": {"access_token": "never-persist-personal-token"},
            },
        )
        assert blocked_yt.status_code == 403, blocked_yt.text

        ps_yt_res = await client.post(
            "/api/v1/accounts/link",
            headers={"Authorization": f"Bearer {human_token}"},
            json={
                "channel_id": channel_id,
                "platform": Platform.YOUTUBE.value,
                "provider": "postsyncer",
                "external_account_id": "7988",
                "display_name": "Canary Data YT",
                "oauth_app_key": "postsyncer-yt-canary",
                "credentials": {"api_token": POSTSYNCER_API_TOKEN, "workspace_id": 42},
            },
        )
        assert ps_yt_res.status_code == 201, ps_yt_res.text
        ps_yt_account_id = str(ps_yt_res.json()["id"])

        ps_ig_res = await client.post(
            "/api/v1/accounts/link",
            headers={"Authorization": f"Bearer {human_token}"},
            json={
                "channel_id": channel_id,
                "platform": Platform.INSTAGRAM.value,
                "provider": "postsyncer",
                "external_account_id": "7983",
                "display_name": "Canary Data IG",
                "oauth_app_key": "postsyncer-ig-canary",
                "credentials": {"api_token": POSTSYNCER_API_TOKEN, "workspace_id": 42},
            },
        )
        assert ps_ig_res.status_code == 201, ps_ig_res.text
        ps_ig_account_id = str(ps_ig_res.json()["id"])

        for resp_text in (ps_yt_res.text, ps_ig_res.text):
            assert POSTSYNCER_API_TOKEN not in resp_text
            assert "encrypted_credentials" not in resp_text

        list_acc_res = await client.get(
            "/api/v1/accounts",
            params={"channel_id": channel_id},
            headers={"Authorization": f"Bearer {agent_token}"},
        )
        assert list_acc_res.status_code == 200, list_acc_res.text
        assert len(list_acc_res.json()) == 2
        assert POSTSYNCER_API_TOKEN not in list_acc_res.text
        assert "encrypted_credentials" not in list_acc_res.text

        async with sessionmaker() as session:
            for acc_id in (ps_yt_account_id, ps_ig_account_id):
                acc_row = await session.get(SocialAccountRow, UUID(acc_id))
                assert acc_row is not None
                assert isinstance(acc_row.encrypted_credentials, bytes)
                assert POSTSYNCER_API_TOKEN.encode("utf-8") not in acc_row.encrypted_credentials
                decrypted = json.loads(cipher.decrypt(acc_row.encrypted_credentials))
                assert decrypted["api_token"] == POSTSYNCER_API_TOKEN
                assert decrypted["workspace_id"] == 42

        # =====================================================================
        # Stage 2: human:approve_launch Gate Wall (403 REST + hidden on /mcp/)
        # -> human approves cleanly
        # =====================================================================
        for non_human_tok in (agent_token, service_token):
            denied_launch = await client.post(
                f"/api/v1/channels/{channel_id}/approve-launch",
                headers={"Authorization": f"Bearer {non_human_tok}"},
                json={"approved": True, "note": "unauthorized launch"},
            )
            assert denied_launch.status_code == 403, denied_launch.text

            visible_tools = await _mcp_list_tools(client, token=non_human_tok, req_id=10)
            assert "list_channels" in visible_tools
            assert HUMAN_GATE_TOOLS.isdisjoint(visible_tools), (
                f"Human gate tools leaked to non-human: {visible_tools}"
            )

        agent_mcp_launch = await _mcp_call_tool(
            client,
            token=agent_token,
            req_id=20,
            name="approve_launch",
            arguments={"channel_id": channel_id, "approved": True},
        )
        _assert_mcp_call_denied(agent_mcp_launch, tool_name="approve_launch")

        human_visible_tools = await _mcp_list_tools(client, token=human_token, req_id=30)
        assert HUMAN_GATE_TOOLS.issubset(human_visible_tools)

        ok_launch = await client.post(
            f"/api/v1/channels/{channel_id}/approve-launch",
            headers={"Authorization": f"Bearer {human_token}"},
            json={"approved": True, "note": "canary launch approved"},
        )
        assert ok_launch.status_code == 200, ok_launch.text
        assert ok_launch.json()["lifecycle_state"] == "first_five_gated"
        assert ok_launch.json()["launch_approved_by"] == "operator-primary"

        # =====================================================================
        # Stage 3: Creative Bible (lumen://bible/... + sha256), FormatRecipe,
        # Open Slots & T-6h sweeper shielding commissioned slots
        # =====================================================================
        bible_sha = "b" * 64
        bible_res = await client.post(
            f"/api/v1/channels/{channel_id}/bible",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={
                "entity_kind": "character",
                "slug": "host-nova",
                "display_name": "Nova Host",
                "content_sha256": bible_sha,
                "payload": {"palette": ["#0f172a", "#38bdf8"], "tone": "crisp"},
            },
        )
        assert bible_res.status_code == 201, bible_res.text
        bible_uri = str(bible_res.json()["uri"])
        assert bible_uri == "lumen://bible/canary-data/character/host-nova@v1"
        assert bible_res.json()["content_sha256"] == bible_sha

        recipe_res = await client.post(
            f"/api/v1/channels/{channel_id}/recipes",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={
                "recipe": {
                    "slug": "data-short-v1",
                    "display_name": "Data Short Explainer",
                    "format_kind": "short_explainer",
                    "version_num": 1,
                    "steps": [
                        {
                            "step_key": "script",
                            "studio_slug": "faceless-explainer",
                            "studio_rev_num": 1,
                        },
                        {
                            "step_key": "produce",
                            "studio_slug": "faceless-explainer",
                            "studio_rev_num": 1,
                            "depends_on": ["script"],
                        },
                    ],
                },
                "config_json": {"aspect_ratio": "9:16"},
            },
        )
        assert recipe_res.status_code == 201, recipe_res.text
        recipe_id = str(recipe_res.json()["id"])
        assert [step["step_key"] for step in recipe_res.json()["steps"]] == ["script", "produce"]

        expired_slot_res = await client.post(
            "/api/v1/slots",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={
                "channel_id": channel_id,
                "slot_key": "canary-ep-expired",
                "scheduled_for": expired_slot_at.isoformat(),
                "target_platforms": [Platform.YOUTUBE.value],
            },
        )
        assert expired_slot_res.status_code == 201, expired_slot_res.text
        expired_slot_id = str(expired_slot_res.json()["id"])

        primary_slot_res = await client.post(
            "/api/v1/slots",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={
                "channel_id": channel_id,
                "recipe_id": recipe_id,
                "slot_key": "canary-ep-01",
                "scheduled_for": primary_slot_at.isoformat(),
                "target_platforms": [Platform.YOUTUBE.value, Platform.INSTAGRAM.value],
            },
        )
        assert primary_slot_res.status_code == 201, primary_slot_res.text
        primary_slot_id = str(primary_slot_res.json()["id"])

        external_ref = "comm-canary-ep-01"
        comm_res = await client.post(
            f"/api/v1/slots/{primary_slot_id}/commission",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={
                "recipe_id": recipe_id,
                "idempotency_key": external_ref,
                "brief": {
                    "studio_slug": "faceless-explainer",
                    "topic": "Geothermal Storage",
                    "title": "How Geothermal Storage Works",
                },
                "requires_paid_spend": False,
            },
        )
        assert comm_res.status_code == 201, comm_res.text
        commission_order_id = str(comm_res.json()["id"])

        sweep_res = await client.post(
            "/api/v1/slots/t6h-sweep",
            headers={"Authorization": f"Bearer {service_token}"},
            json={"now": t0.isoformat()},
        )
        assert sweep_res.status_code == 200, sweep_res.text
        assert sweep_res.json()["released_count"] == 1
        assert sweep_res.json()["released_slots"][0]["id"] == expired_slot_id
        assert sweep_res.json()["released_slots"][0]["hold_state"] == SlotHoldState.RELEASED.value

        slots_after_sweep = await client.get(
            "/api/v1/slots",
            params={"channel_id": channel_id},
            headers={"Authorization": f"Bearer {agent_token}"},
        )
        assert slots_after_sweep.status_code == 200, slots_after_sweep.text
        slot_states = {item["id"]: item["hold_state"] for item in slots_after_sweep.json()}
        assert slot_states[expired_slot_id] == SlotHoldState.RELEASED.value
        assert slot_states[primary_slot_id] == SlotHoldState.COMMISSIONED.value

        # =====================================================================
        # Stage 4: LumenStudioClientPlugin commission -> context endpoint ->
        # signed HMAC order.delivered webhook (plus 401/403 tampering checks)
        # -> Episode-Grouped DailiesReview@v1 (1 Card = 1 Post)
        # =====================================================================
        studio_order = await studio_plugin.submit_commission(
            external_ref,
            {
                "studio_slug": "faceless-explainer",
                "step_key": "produce",
                "topic": "Geothermal Storage",
                "title": "How Geothermal Storage Works",
                "requires_paid_spend": False,
            },
            idempotency_key="studio-submit-canary-ep-01",
        )
        studio_order_id = str(studio_order["studio_order_id"])
        assert studio_order_id == studio_server.studio_order_id
        assert len(studio_server.submitted_orders) == 1
        assert studio_server.submitted_orders[0]["external_ref"] == external_ref

        ctx_res = await client.get(f"/api/v1/commissions/{external_ref}/context")
        assert ctx_res.status_code == 200, ctx_res.text
        ctx_body = ctx_res.json()
        assert ctx_body["external_ref"] == external_ref
        assert ctx_body["channel"]["slug"] == "canary-data"
        assert ctx_body["slot"]["id"] == primary_slot_id
        assert ctx_body["commission_order"]["id"] == commission_order_id
        assert len(ctx_body["bible"]) == 1
        assert ctx_body["bible"][0]["uri"] == bible_uri
        assert ctx_body["bible"][0]["content_sha256"] == bible_sha

        v1_digest = "1" * 64
        v1_idem = f"order.delivered:{external_ref}:v1"
        v1_body = _build_delivered_webhook_bytes(
            external_ref=external_ref,
            deliverable_version=1,
            digest_sha256=v1_digest,
            title="How Geothermal Storage Works",
            caption="Deep geothermal wells keep turbines spinning 24/7.",
            idempotency_key=v1_idem,
        )
        v1_sig = sign_webhook_payload(v1_body, webhook_secret)
        assert studio_plugin.verify_signature(v1_body, v1_sig, webhook_secret) is True

        # Missing signature -> 401; tampered signature -> 403.
        missing_sig_res = await client.post(
            "/api/v1/commissions/webhooks",
            content=v1_body,
            headers={
                "Content-Type": "application/json",
                "Idempotency-Key": v1_idem,
                "X-Lumen-Event": "order.delivered",
            },
        )
        assert missing_sig_res.status_code == 401, missing_sig_res.text

        tampered_sig_res = await client.post(
            "/api/v1/commissions/webhooks",
            content=v1_body,
            headers={
                "Content-Type": "application/json",
                "Idempotency-Key": v1_idem,
                "X-Lumen-Event": "order.delivered",
                "X-Lumen-Signature-256": sign_webhook_payload(b'{"tampered":true}', webhook_secret),
            },
        )
        assert tampered_sig_res.status_code == 403, tampered_sig_res.text

        ok_v1_wh = await client.post(
            "/api/v1/commissions/webhooks",
            content=v1_body,
            headers={
                "Content-Type": "application/json",
                "Idempotency-Key": v1_idem,
                "X-Lumen-Event": "order.delivered",
                "X-Lumen-Signature-256": v1_sig,
            },
        )
        assert ok_v1_wh.status_code == 200, ok_v1_wh.text
        dailies_v1_id = str(ok_v1_wh.json()["dailies_review_id"])
        assert ok_v1_wh.json()["deliverable_version"] == 1

        dailies_v1_res = await client.get(
            f"/api/v1/dailies/{dailies_v1_id}",
            headers={"Authorization": f"Bearer {agent_token}"},
        )
        assert dailies_v1_res.status_code == 200, dailies_v1_res.text
        v1_card = dailies_v1_res.json()["card"]
        assert dailies_v1_res.json()["decision"] == "pending"
        assert len(v1_card["platform_targets"]) == 2
        assert {t["platform"] for t in v1_card["platform_targets"]} == {
            Platform.YOUTUBE.value,
            Platform.INSTAGRAM.value,
        }
        async with sessionmaker() as session:
            v1_rows = list(
                (
                    await session.execute(
                        select(DailiesReviewRow).where(
                            DailiesReviewRow.commission_order_id == UUID(commission_order_id)
                        )
                    )
                )
                .scalars()
                .all()
            )
            assert len(v1_rows) == 1

        # =====================================================================
        # Stage 5: human:approve_first_five + human:approve_dailies Gate Wall
        # -> live PG19 LISTEN/NOTIFY immediate reactive dispatch via PostSyncer
        # =====================================================================
        denied_dailies = await client.post(
            f"/api/v1/dailies/{dailies_v1_id}/approve",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={"decision": "approved", "approve_first_five": False},
        )
        assert denied_dailies.status_code == 403, denied_dailies.text

        denied_ff = await client.post(
            f"/api/v1/dailies/{dailies_v1_id}/first-five",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={"channel_id": channel_id, "approved": True},
        )
        assert denied_ff.status_code == 403, denied_ff.text

        for gate_tool, gate_args, req_id in (
            ("approve_dailies", {"dailies_review_id": dailies_v1_id, "decision": "approved"}, 40),
            (
                "approve_first_five",
                {
                    "channel_id": channel_id,
                    "dailies_review_id": dailies_v1_id,
                    "approved": True,
                },
                41,
            ),
        ):
            denied_mcp = await _mcp_call_tool(
                client,
                token=agent_token,
                req_id=req_id,
                name=gate_tool,
                arguments=gate_args,
            )
            _assert_mcp_call_denied(denied_mcp, tool_name=gate_tool)

        blocked_ff_evt = asyncio.Event()
        ps_dispatched_outcomes: list[DispatchOutcome] = []
        ps_dispatched_evt = asyncio.Event()
        direct_dispatched_outcomes: list[DispatchOutcome] = []
        direct_dispatched_evt = asyncio.Event()
        active_dispatch_stage = "postsyncer"

        def _on_outcome(outcome: DispatchOutcome) -> None:
            if outcome.status == DispatchStatus.BLOCKED_FIRST_FIVE:
                blocked_ff_evt.set()
            elif outcome.status == DispatchStatus.DISPATCHED:
                if active_dispatch_stage == "postsyncer":
                    ps_dispatched_outcomes.append(outcome)
                    if len(ps_dispatched_outcomes) >= 2:
                        ps_dispatched_evt.set()
                elif active_dispatch_stage == "direct":
                    direct_dispatched_outcomes.append(outcome)
                    if len(direct_dispatched_outcomes) >= 2:
                        direct_dispatched_evt.set()

        worker = ReactiveDispatchWorker(
            sessionmaker,
            registry=registry,
            cipher=cipher,
            database_url=pg_settings.database_url.get_secret_value(),
            transit_store=r2_store,
            on_outcome=_on_outcome,
        )

        s5_ready = asyncio.Event()
        s5_stop = asyncio.Event()
        s5_listener = asyncio.create_task(
            worker.run_listener(
                stop_event=s5_stop,
                poll_timeout=0.1,
                on_ready=s5_ready,
                now_fn=lambda: t0,
            )
        )
        try:
            await asyncio.wait_for(s5_ready.wait(), timeout=20.0)

            # Approving Dailies without clearing first-five MUST block dispatch via LISTEN.
            ok_dailies_v1 = await client.post(
                f"/api/v1/dailies/{dailies_v1_id}/approve",
                headers={"Authorization": f"Bearer {human_token}"},
                json={"decision": "approved", "approve_first_five": False, "note": "v1 cut ok"},
            )
            assert ok_dailies_v1.status_code == 200, ok_dailies_v1.text
            await asyncio.wait_for(blocked_ff_evt.wait(), timeout=20.0)
            assert len(ps_server.posts) == 0

            # Clearing first-five wakes LISTEN immediately and books both platforms on PostSyncer.
            ok_ff_v1 = await client.post(
                f"/api/v1/dailies/{dailies_v1_id}/first-five",
                headers={"Authorization": f"Bearer {human_token}"},
                json={"channel_id": channel_id, "approved": True, "note": "first-five #1 ok"},
            )
            assert ok_ff_v1.status_code == 200, ok_ff_v1.text
            assert ok_ff_v1.json()["published_count"] == 1
            await asyncio.wait_for(ps_dispatched_evt.wait(), timeout=20.0)
        finally:
            s5_stop.set()
            await asyncio.wait_for(s5_listener, timeout=20.0)

        ps_by_platform = {o.platform: o for o in ps_dispatched_outcomes}
        assert set(ps_by_platform.keys()) == {Platform.YOUTUBE, Platform.INSTAGRAM}
        yt_ps_outcome = ps_by_platform[Platform.YOUTUBE]
        ig_ps_outcome = ps_by_platform[Platform.INSTAGRAM]
        assert yt_ps_outcome.remote_post_id is not None
        assert yt_ps_outcome.remote_post_id.startswith("ps:")
        assert ig_ps_outcome.remote_post_id is not None
        assert ig_ps_outcome.remote_post_id.startswith("ps:")
        assert yt_ps_outcome.delivery_id is not None
        assert ig_ps_outcome.delivery_id is not None
        yt_ps_delivery_id = yt_ps_outcome.delivery_id
        ig_ps_delivery_id = ig_ps_outcome.delivery_id

        async with sessionmaker() as session:
            yt_ps_row = await session.get(DeliveryRow, yt_ps_delivery_id)
            ig_ps_row = await session.get(DeliveryRow, ig_ps_delivery_id)
            slot_row = await session.get(SlotRow, UUID(primary_slot_id))
            assert yt_ps_row is not None and ig_ps_row is not None and slot_row is not None
            assert yt_ps_row.state == DeliveryState.SCHEDULED.value
            assert ig_ps_row.state == DeliveryState.SCHEDULED.value
            assert yt_ps_row.publisher_backend == PublisherBackend.POSTSYNCER.value
            assert ig_ps_row.publisher_backend == PublisherBackend.POSTSYNCER.value
            assert slot_row.hold_state == SlotHoldState.BOOKED.value
            assert slot_row.scheduled_for == primary_slot_at

        # =====================================================================
        # Stage 6: DeleteFailedError / DELETE_FAILED (502) blocks re-booking
        # loudly -> Atomic Recall confirms 0 live duplicates & preserves slot_at
        # in REWORKING (shielded from T-6h sweep) -> P0 rework via Studio -> @v2
        # =====================================================================
        async def _postsyncer_remote_delete(delivery: DeliveryRow) -> bool:
            assert delivery.remote_post_id is not None
            async with sessionmaker() as read_session:
                acc = await read_session.get(SocialAccountRow, delivery.social_account_id)
                assert acc is not None
                creds = json.loads(cipher.decrypt(acc.encrypted_credentials))
            receipt = await postsyncer_plugin.delete_remote(
                platform=Platform(delivery.platform),
                remote_post_id=delivery.remote_post_id,
                credentials=creds,
            )
            return receipt.deleted

        app.state.remote_delete_fn = _postsyncer_remote_delete
        ps_server.fail_delete = True

        recall_502 = await client.post(
            f"/api/v1/deliveries/{yt_ps_delivery_id}/atomic-recall",
            headers={"Authorization": f"Bearer {human_token}"},
            json={"reason": "P0 audio sync drift", "delete_remote": True},
        )
        assert recall_502.status_code == 502, recall_502.text

        async with sessionmaker() as session:
            failed_yt = await session.get(DeliveryRow, yt_ps_delivery_id)
            assert failed_yt is not None
            assert failed_yt.state == DeliveryState.DELETE_FAILED.value
            assert failed_yt.last_error

        # Both worker dispatch AND REST re-booking MUST fail loudly while DELETE_FAILED exists.
        blocked_dispatch = await worker.dispatch_delivery(yt_ps_delivery_id, now=t0)
        assert blocked_dispatch.status == DispatchStatus.BLOCKED_DELETE_FAILED

        blocked_rebook = await client.post(
            "/api/v1/deliveries/schedule",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={
                "slot_id": primary_slot_id,
                "social_account_id": ps_yt_account_id,
                "dailies_review_id": dailies_v1_id,
                "platform": Platform.YOUTUBE.value,
                "post_type": PostType.YOUTUBE_SHORT.value,
                "idempotency_key": "rebook-blocked-while-delete-failed",
                "title": "Should Not Double Book",
                "text": "Blocked by delete_failed row",
            },
        )
        assert blocked_rebook.status_code == 409, blocked_rebook.text

        # Once remote delete recovers, Atomic Recall verifies 0 live duplicates & holds REWORKING.
        ps_server.fail_delete = False
        yt_recalled = await worker.execute_atomic_recall(
            yt_ps_delivery_id,
            reason="P0 audio sync drift",
            delete_remote=True,
            now=t0,
        )
        ig_recalled = await worker.execute_atomic_recall(
            ig_ps_delivery_id,
            reason="P0 audio sync drift",
            delete_remote=True,
            now=t0,
        )
        for rec in (yt_recalled, ig_recalled):
            assert rec.verified_zero_duplicates is True
            assert rec.remote_absent is True
            assert rec.active_db_deliveries == 0
            assert rec.live_duplicate_count == 0
            assert rec.has_delete_failed is False
        assert len(ps_server.posts) == 0

        async with sessionmaker() as session:
            reworking_slot = await session.get(SlotRow, UUID(primary_slot_id))
            assert reworking_slot is not None
            assert reworking_slot.hold_state == SlotHoldState.REWORKING.value
            assert reworking_slot.scheduled_for == primary_slot_at

        # T-6h sweeper MUST shield the REWORKING slot even though primary_slot_at is inside T-6h.
        rework_sweep = await client.post(
            "/api/v1/slots/t6h-sweep",
            headers={"Authorization": f"Bearer {service_token}"},
            json={"now": t0.isoformat()},
        )
        assert rework_sweep.status_code == 200, rework_sweep.text
        assert rework_sweep.json()["released_count"] == 0

        # Trigger P0 rework via LumenStudioClientPlugin and deliver signed Deliverable@v2.
        rework_resp = await studio_plugin.request_rework(
            studio_order_id,
            "P0 recall: fix audio sync drift and deliver cut v2",
            notes={"target_step_key": "produce"},
            idempotency_key="rework-canary-ep-01-v2",
        )
        rewound_tasks = rework_resp["rewound_task_ids"]
        assert isinstance(rewound_tasks, list) and len(rewound_tasks) == 1
        assert len(studio_server.rework_requests) == 1
        assert studio_server.rework_requests[0]["target_step_key"] == "produce"

        v2_digest = "2" * 64
        v2_idem = f"order.delivered:{external_ref}:v2"
        v2_body = _build_delivered_webhook_bytes(
            external_ref=external_ref,
            deliverable_version=2,
            digest_sha256=v2_digest,
            title="How Geothermal Storage Works (Cut 2)",
            caption="Deep geothermal wells keep turbines spinning 24/7 — synced cut.",
            idempotency_key=v2_idem,
        )
        v2_sig = sign_webhook_payload(v2_body, webhook_secret)
        ok_v2_wh = await client.post(
            "/api/v1/commissions/webhooks",
            content=v2_body,
            headers={
                "Content-Type": "application/json",
                "Idempotency-Key": v2_idem,
                "X-Lumen-Event": "order.delivered",
                "X-Lumen-Signature-256": v2_sig,
            },
        )
        assert ok_v2_wh.status_code == 200, ok_v2_wh.text
        dailies_v2_id = str(ok_v2_wh.json()["dailies_review_id"])
        assert dailies_v2_id != dailies_v1_id
        assert ok_v2_wh.json()["deliverable_version"] == 2

        # Drain Stage 6 outbox events (recall cleanup / commission.delivered) before Stage 7 LISTEN.
        await worker.drain_outbox(now=t0)

        # =====================================================================
        # Stage 7: Channel cutover to direct -> @v2 approved -> reactive dispatch
        # via direct-youtube + direct-instagram with R2 immediate cleanup &
        # PT quota debit
        # =====================================================================
        clip_path = tmp_path / "canary_ep01_v2.mp4"
        clip_path.write_bytes(SAMPLE_MP4_BYTES)

        async with sessionmaker() as session, session.begin():
            ch_row = await session.get(ChannelRow, UUID(channel_id))
            assert ch_row is not None
            ch_row.publisher_backend = PublisherBackend.DIRECT.value
            ch_row.draft_mode = False

            for old_acc_id in (ps_yt_account_id, ps_ig_account_id):
                old_acc = await session.get(SocialAccountRow, UUID(old_acc_id))
                assert old_acc is not None
                old_acc.status = AccountStatus.DISABLED.value

            slot_row = await session.get(SlotRow, UUID(primary_slot_id))
            assert slot_row is not None
            slot_row.metadata_json = {"local_media_paths": [str(clip_path)]}

        direct_yt_acc_res = await client.post(
            "/api/v1/accounts/link",
            headers={"Authorization": f"Bearer {human_token}"},
            json={
                "channel_id": channel_id,
                "platform": Platform.YOUTUBE.value,
                "provider": "google",
                "external_account_id": "UC_canary_direct_ok",
                "display_name": "Canary Data",
                "handle": "@canarydata",
                "oauth_app_key": "google-direct-canary",
                "credentials": {"access_token": DIRECT_YT_ACCESS_TOKEN},
            },
        )
        assert direct_yt_acc_res.status_code == 201, direct_yt_acc_res.text
        direct_yt_account_id = str(direct_yt_acc_res.json()["id"])

        direct_ig_acc_res = await client.post(
            "/api/v1/accounts/link",
            headers={"Authorization": f"Bearer {human_token}"},
            json={
                "channel_id": channel_id,
                "platform": Platform.INSTAGRAM.value,
                "provider": "meta",
                "external_account_id": "ig_canary_acct_01",
                "display_name": "Canary Data IG",
                "oauth_app_key": "meta-direct-canary",
                "credentials": {"access_token": DIRECT_IG_ACCESS_TOKEN},
            },
        )
        assert direct_ig_acc_res.status_code == 201, direct_ig_acc_res.text

        active_dispatch_stage = "direct"
        s7_ready = asyncio.Event()
        s7_stop = asyncio.Event()
        s7_listener = asyncio.create_task(
            worker.run_listener(
                stop_event=s7_stop,
                poll_timeout=0.1,
                on_ready=s7_ready,
                now_fn=lambda: t0,
            )
        )
        try:
            await asyncio.wait_for(s7_ready.wait(), timeout=20.0)

            ok_v2_approve = await client.post(
                f"/api/v1/dailies/{dailies_v2_id}/approve",
                headers={"Authorization": f"Bearer {human_token}"},
                json={
                    "decision": "approved",
                    "approve_first_five": True,
                    "note": "v2 approved after direct cutover",
                },
            )
            assert ok_v2_approve.status_code == 200, ok_v2_approve.text
            assert ok_v2_approve.json()["first_five_approved"] is True
            await asyncio.wait_for(direct_dispatched_evt.wait(), timeout=20.0)
        finally:
            s7_stop.set()
            await asyncio.wait_for(s7_listener, timeout=20.0)

        direct_by_platform = {o.platform: o for o in direct_dispatched_outcomes}
        assert set(direct_by_platform.keys()) == {Platform.YOUTUBE, Platform.INSTAGRAM}
        assert direct_by_platform[Platform.YOUTUBE].remote_post_id == "yt_direct_v2_001"
        assert direct_by_platform[Platform.INSTAGRAM].remote_post_id == "ig_direct_v2_001"
        assert direct_server.youtube_uploads == 1
        assert direct_server.instagram_publishes == 1
        assert len(direct_server.seen_r2_urls) == 2
        assert all(R2_SIG_MARKER in url for url in direct_server.seen_r2_urls)

        yt_direct_delivery_id = direct_by_platform[Platform.YOUTUBE].delivery_id
        ig_direct_delivery_id = direct_by_platform[Platform.INSTAGRAM].delivery_id
        assert yt_direct_delivery_id is not None and ig_direct_delivery_id is not None

        # Verify R2 transit immediate cleanup, PG19 slot/deliveries, and PT quota debits.
        async with sessionmaker() as session:
            yt_direct_row = await session.get(DeliveryRow, yt_direct_delivery_id)
            ig_direct_row = await session.get(DeliveryRow, ig_direct_delivery_id)
            final_slot = await session.get(SlotRow, UUID(primary_slot_id))
            assert yt_direct_row is not None and ig_direct_row is not None
            assert final_slot is not None
            assert yt_direct_row.publisher_backend == PublisherBackend.DIRECT.value
            assert ig_direct_row.publisher_backend == PublisherBackend.DIRECT.value
            assert yt_direct_row.state == DeliveryState.SCHEDULED.value
            assert ig_direct_row.state == DeliveryState.PUBLISHED.value
            assert final_slot.hold_state == SlotHoldState.BOOKED.value
            assert final_slot.scheduled_for == primary_slot_at

            transit_rows = list((await session.execute(select(R2TransitObjectRow))).scalars().all())
            assert len(transit_rows) == 2
            assert all(row.deleted_at is not None for row in transit_rows)
            assert all(r2_store.object_exists(row.r2_key) is False for row in transit_rows)
            assert len(mock_s3.objects) == 0
            assert len(mock_s3.uploaded_keys) == 2
            assert len(mock_s3.deleted_keys) == 2

            pt_day = current_pt_date(t0)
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
            assert quotas[("google-direct-canary", "yt_uploads")] == 1
            assert quotas[("google-direct-canary", "yt_units")] == 1600
            assert quotas[("meta-direct-canary", "ig_publish")] == 1

        quota_api = await client.get(
            "/api/v1/quota/summary",
            params={"now": t0.isoformat()},
            headers={"Authorization": f"Bearer {human_token}"},
        )
        assert quota_api.status_code == 200, quota_api.text
        assert quota_api.json()["bucket_date_pt"] == current_pt_date(t0).isoformat()

        # =====================================================================
        # Stage 8: Comment ingestion + human:public_reply Gate Wall
        # (hidden from agent /mcp -> human approves -> executed via direct YT)
        # =====================================================================
        thread_res = await client.post(
            "/api/v1/comments/threads",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={
                "channel_id": channel_id,
                "social_account_id": direct_yt_account_id,
                "platform": Platform.YOUTUBE.value,
                "remote_thread_id": "yt_comment_parent_001",
                "remote_post_id": "yt_direct_v2_001",
                "comment_text": "Where is the geothermal heat-flow dataset from?",
                "author_name": "curious_viewer",
                "delivery_id": str(yt_direct_delivery_id),
            },
        )
        assert thread_res.status_code == 201, thread_res.text
        thread_id = str(thread_res.json()["id"])
        assert thread_res.json()["reply_status"] == CommentReplyStatus.OPEN.value

        reply_copy = "Data comes from the US EIA and IEA Geothermal 2026 reports."
        queue_res = await client.post(
            f"/api/v1/comments/{thread_id}/queue-reply",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={"draft_text": reply_copy},
        )
        assert queue_res.status_code == 200, queue_res.text
        assert queue_res.json()["reply_status"] == CommentReplyStatus.PENDING_HUMAN_APPROVAL.value

        # Agent blocked on REST, hidden/blocked on /mcp/, and blocked in DirectYouTubePublisher.
        denied_reply_rest = await client.post(
            f"/api/v1/comments/{thread_id}/approve-reply",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={"reply_text": reply_copy, "approved": True},
        )
        assert denied_reply_rest.status_code == 403, denied_reply_rest.text

        agent_tools_stage8 = await _mcp_list_tools(client, token=agent_token, req_id=50)
        assert "approve_comment_reply" not in agent_tools_stage8
        denied_reply_mcp = await _mcp_call_tool(
            client,
            token=agent_token,
            req_id=55,
            name="approve_comment_reply",
            arguments={
                "comment_thread_id": thread_id,
                "reply_text": reply_copy,
                "approved": True,
            },
        )
        _assert_mcp_call_denied(denied_reply_mcp, tool_name="approve_comment_reply")

        async with sessionmaker() as session:
            yt_acc_row = await session.get(SocialAccountRow, UUID(direct_yt_account_id))
            assert yt_acc_row is not None
            direct_yt_creds = json.loads(cipher.decrypt(yt_acc_row.encrypted_credentials))
            direct_yt_external_id = yt_acc_row.external_account_id
            direct_yt_display_name = yt_acc_row.display_name
            direct_yt_handle = yt_acc_row.handle

        with pytest.raises(GateRejectedError):
            await direct_yt_plugin.reply_to_comment(
                parent_comment_id="yt_comment_parent_001",
                text=reply_copy,
                credentials=direct_yt_creds,
                human_approved=False,
            )

        approved_reply_res = await client.post(
            f"/api/v1/comments/{thread_id}/approve-reply",
            headers={"Authorization": f"Bearer {human_token}"},
            json={"reply_text": reply_copy, "approved": True},
        )
        assert approved_reply_res.status_code == 200, approved_reply_res.text
        assert approved_reply_res.json()["reply_status"] == CommentReplyStatus.REPLIED.value
        assert approved_reply_res.json()["approved_by_actor"] == "operator-primary"

        reply_out = await direct_yt_plugin.reply_to_comment(
            parent_comment_id="yt_comment_parent_001",
            text=str(approved_reply_res.json()["reply_draft_text"]),
            credentials={
                **direct_yt_creds,
                "channel_id": direct_yt_external_id,
                "channel_title": direct_yt_display_name,
                "handle": direct_yt_handle,
                "expected_channel_id": direct_yt_external_id,
            },
            human_approved=True,
            approved_by_actor=str(approved_reply_res.json()["approved_by_actor"]),
        )
        assert reply_out["id"] == "yt_reply_canary_001"
        assert direct_server.posted_replies == [
            {
                "parentId": "yt_comment_parent_001",
                "textOriginal": reply_copy,
            }
        ]

        # =====================================================================
        # Final Zero-Leak Audit across PG19 tables and structured log output
        # =====================================================================
        forbidden_secrets = (
            R2_SIG_MARKER,
            "X-Amz-Signature",
            R2_HOST,
            POSTSYNCER_API_TOKEN,
            DIRECT_YT_ACCESS_TOKEN,
            DIRECT_IG_ACCESS_TOKEN,
            STUDIO_AUTH_TOKEN,
        )
        async with sessionmaker() as session:
            all_deliveries = list((await session.execute(select(DeliveryRow))).scalars().all())
            all_events = list((await session.execute(select(EventRow))).scalars().all())
            all_transit = list((await session.execute(select(R2TransitObjectRow))).scalars().all())

            for deliv in all_deliveries:
                dumped = json.dumps(deliv.payload_json) + (deliv.last_error or "")
                for secret in forbidden_secrets:
                    assert secret not in dumped
            for ev in all_events:
                dumped = json.dumps(ev.payload_json)
                for secret in forbidden_secrets:
                    assert secret not in dumped
            for tr in all_transit:
                for secret in forbidden_secrets:
                    assert secret not in tr.r2_key

        captured = capsys.readouterr()
        combined_logs = captured.out + captured.err
        for secret in forbidden_secrets:
            assert secret not in combined_logs
