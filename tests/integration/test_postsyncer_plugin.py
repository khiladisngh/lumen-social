from __future__ import annotations

import ast
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
from lumen_pub_postsyncer import (
    PLUGIN_ID,
    SUPPORTED_PLATFORMS,
    PostSyncerPublisherPlugin,
    is_postsyncer_post_id,
    make_postsyncer_post_id,
    strip_postsyncer_prefix,
)
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from lumen_social.app.bus import SocialCommandBus
from lumen_social.domain.commands import (
    ApproveChannelLaunchCmd,
    CommissionSlotCmd,
    CreateChannelCmd,
    CreateSlotCmd,
    ScheduleDeliveryCmd,
    SubmitDailiesDecisionCmd,
    VerifiedActor,
)
from lumen_social.domain.dailies import DailiesCard, DailiesMediaAsset, PlatformPostPreview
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
from lumen_social.infra.db.models import DeliveryRow, SlotRow
from lumen_social.infra.dispatch.worker import DispatchStatus, ReactiveDispatchWorker
from lumen_social.sdk import (
    PluginError,
    PluginKind,
    PluginRegistry,
    PublishRequest,
    assert_publisher_plugin_conforms,
)

FORBIDDEN_PLUGIN_IMPORTS = {
    "boto3",
    "botocore",
    "fastapi",
    "fastmcp",
    "lumen_studio",
    "psycopg",
    "sqlalchemy",
    "structlog",
}

FORBIDDEN_LUMEN_SOCIAL_SUBMODULES = {"infra", "app", "surfaces"}


class _MockPostSyncerServer:
    """Deterministic in-memory HTTP backend for PostSyncerPublisherPlugin tests."""

    def __init__(self) -> None:
        self.next_media_id = 1000
        self.next_post_id = 2000
        self.posts: dict[int, dict[str, Any]] = {}
        self.calls: list[tuple[str, str]] = []
        self.fail_delete = False
        self.ghost_after_delete = False
        self.fail_media_upload = False

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/api/v1")
        self.calls.append((request.method, path))

        if request.headers.get("Authorization") != "Bearer ps-test-secret-token":
            return httpx.Response(401, json={"error": "unauthorized"})

        if request.method == "POST" and path == "/media":
            if self.fail_media_upload:
                raw_text = request.content.decode("utf-8", errors="ignore")
                return httpx.Response(502, text=f"upstream fetch failed for {raw_text}")
            self.next_media_id += 1
            return httpx.Response(201, json={"data": {"id": self.next_media_id}})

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
                        "post_url": f"https://example.com/p/{pid}",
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
                return httpx.Response(500, json={"error": "postsyncer delete error"})
            if not self.ghost_after_delete:
                self.posts.pop(pid, None)
            return httpx.Response(200, json={"deleted": True})

        if request.method == "GET" and path.startswith("/analytics/posts/"):
            pid = int(path.removeprefix("/analytics/posts/"))
            return httpx.Response(
                200,
                json={
                    "data": {
                        "post_id": pid,
                        "total": {
                            "views": 18500,
                            "likes": 940,
                            "comments": 65,
                            "shares": 120,
                            "watch_time_sec": "4200.50",
                            "estimated_revenue_usd": "12.750000",
                        },
                    }
                },
            )

        if request.method == "GET" and path.startswith("/analytics/accounts/"):
            acc_id = path.removeprefix("/analytics/accounts/")
            return httpx.Response(
                200,
                json={
                    "data": {
                        "account_id": acc_id,
                        "platform_posts": [
                            {
                                "post_id": 2001,
                                "views": 10000,
                                "likes": 500,
                                "comments": 30,
                                "shares": 40,
                            },
                            {
                                "post_id": 2002,
                                "views": 8500,
                                "likes": 440,
                                "comments": 35,
                                "shares": 80,
                            },
                        ],
                    }
                },
            )

        return httpx.Response(404, json={"error": f"unhandled {request.method} {path}"})


def test_postsyncer_plugin_conformance_and_import_purity() -> None:
    plugin = PostSyncerPublisherPlugin(api_token="ps-secret-never-shown")
    manifest = assert_publisher_plugin_conforms(plugin)
    assert manifest.plugin_id == PLUGIN_ID
    assert manifest.kind == PluginKind.PUBLISHER
    assert plugin.backend() == PublisherBackend.POSTSYNCER
    assert plugin.supported_platforms() == SUPPORTED_PLATFORMS
    assert "ps-secret-never-shown" not in repr(plugin)

    assert make_postsyncer_post_id(2001) == "ps:2001"
    assert make_postsyncer_post_id("ps:2001") == "ps:2001"
    assert is_postsyncer_post_id("ps:2001") is True
    assert is_postsyncer_post_id("2001") is False
    assert strip_postsyncer_prefix("ps:2001") == "2001"

    with pytest.raises(ValueError):
        PostSyncerPublisherPlugin(base_url="https://user:pass@postsyncer.com/api/v1")

    # Enforce strict hexagonal boundary: plugin imports ONLY domain/sdk/stdlib/pydantic/httpx.
    repo_root = Path(__file__).resolve().parents[2]
    pkg_dir = repo_root / "plugins" / "publisher-postsyncer" / "src" / "lumen_pub_postsyncer"
    py_files = sorted(pkg_dir.rglob("*.py"))
    assert len(py_files) >= 2
    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    parts = alias.name.split(".")
                    assert parts[0] not in FORBIDDEN_PLUGIN_IMPORTS, f"{py_file}: {alias.name}"
                    if parts[0] == "lumen_social" and len(parts) > 1:
                        assert parts[1] not in FORBIDDEN_LUMEN_SOCIAL_SUBMODULES, (
                            f"{py_file}: {alias.name}"
                        )
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                parts = node.module.split(".")
                assert parts[0] not in FORBIDDEN_PLUGIN_IMPORTS, f"{py_file}: {node.module}"
                if parts[0] == "lumen_social" and len(parts) > 1:
                    assert parts[1] not in FORBIDDEN_LUMEN_SOCIAL_SUBMODULES, (
                        f"{py_file}: {node.module}"
                    )


@pytest.mark.asyncio
async def test_postsyncer_http_upload_booking_verify_recall_delete_failed_and_analytics() -> None:
    server = _MockPostSyncerServer()
    plugin = PostSyncerPublisherPlugin(
        transport=httpx.MockTransport(server.handler),
        workspace_id=42,
    )
    creds: dict[str, object] = {"api_token": "ps-test-secret-token", "workspace_id": 42}
    scheduled_at = datetime(2026, 12, 27, 14, 0, tzinfo=UTC)

    # 1. Media upload + idempotent ps:<id> schedule booking.
    req = PublishRequest(
        delivery_id=uuid4(),
        slot_id=uuid4(),
        platform=Platform.YOUTUBE,
        post_type=PostType.YOUTUBE_SHORT,
        external_account_id="7988",
        idempotency_key="ps-idem-001",
        title="Global Wind Capacity 2015-2026",
        text="Offshore turbines tripled average rotor output.",
        scheduled_for=scheduled_at,
        extra={"channel_title": "Pointstat", "media_bytes": b"fake-mp4-bytes"},
    )
    receipt = await plugin.publish_or_schedule(req, credentials=creds)
    assert receipt.remote_post_id == "ps:2001"
    assert receipt.state == DeliveryState.SCHEDULED
    assert receipt.remote_url == "https://example.com/p/2001"

    # Re-calling with the exact same idempotency_key returns cached ps:2001 without a second POST.
    calls_before = len(server.calls)
    dup_receipt = await plugin.publish_or_schedule(req, credentials=creds)
    assert dup_receipt.remote_post_id == "ps:2001"
    assert len(server.calls) == calls_before

    # 2. Draft booking returns DeliveryState.STAGED.
    draft_req = PublishRequest(
        delivery_id=uuid4(),
        slot_id=uuid4(),
        platform=Platform.INSTAGRAM,
        post_type=PostType.INSTAGRAM_REEL,
        external_account_id="7983",
        idempotency_key="ps-idem-draft-001",
        text="Draft reel copy.",
        draft_mode=True,
    )
    draft_receipt = await plugin.publish_or_schedule(draft_req, credentials=creds)
    assert draft_receipt.remote_post_id == "ps:2002"
    assert draft_receipt.state == DeliveryState.STAGED

    # 3. Signed transit URL is never leaked in errors when media staging fails.
    server.fail_media_upload = True
    signed_url = "https://r2.example.com/bucket/clip.mp4?X-Amz-Signature=deadbeef123456"
    with pytest.raises(PluginError) as exc_info:
        await plugin.publish_or_schedule(
            PublishRequest(
                delivery_id=uuid4(),
                slot_id=uuid4(),
                platform=Platform.INSTAGRAM,
                post_type=PostType.INSTAGRAM_REEL,
                external_account_id="7983",
                idempotency_key="ps-idem-fail-upload",
                text="Should scrub URL.",
            ),
            credentials=creds,
            transit_urls={"transit/clip.mp4": signed_url},
        )
    assert "deadbeef123456" not in str(exc_info.value)
    assert "ps-test-secret-token" not in str(exc_info.value)
    server.fail_media_upload = False

    # 4. Status verification + failing delete + ghost delete + verified clean delete.
    live_status = await plugin.get_delivery_status(
        platform=Platform.YOUTUBE,
        remote_post_id="ps:2001",
        credentials=creds,
    )
    assert live_status["exists"] is True
    assert live_status["remote_post_id"] == "ps:2001"

    server.fail_delete = True
    with pytest.raises(DeleteFailedError):
        await plugin.delete_remote(
            platform=Platform.YOUTUBE,
            remote_post_id="ps:2001",
            credentials=creds,
        )
    server.fail_delete = False

    server.ghost_after_delete = True
    with pytest.raises(DeleteFailedError, match="still reported active"):
        await plugin.delete_remote(
            platform=Platform.YOUTUBE,
            remote_post_id="ps:2001",
            credentials=creds,
        )
    server.ghost_after_delete = False

    del_receipt = await plugin.delete_remote(
        platform=Platform.YOUTUBE,
        remote_post_id="ps:2001",
        credentials=creds,
    )
    assert del_receipt.deleted is True
    assert del_receipt.remote_post_id == "ps:2001"

    after_status = await plugin.get_delivery_status(
        platform=Platform.YOUTUBE,
        remote_post_id="ps:2001",
        credentials=creds,
    )
    assert after_status["exists"] is False

    # 5. Post analytics & account analytics.
    snap = await plugin.get_post_analytics(
        platform=Platform.YOUTUBE,
        remote_post_id="ps:2001",
        credentials=creds,
    )
    assert snap.remote_post_id == "ps:2001"
    assert snap.views == 18500
    assert snap.likes == 940

    acc_summary = await plugin.get_account_analytics(
        platform=Platform.YOUTUBE,
        external_account_id="7988",
        credentials=creds,
    )
    assert acc_summary["post_count"] == 2
    assert acc_summary["totals"] == {
        "views": 18500,
        "likes": 940,
        "comments": 65,
        "shares": 120,
    }


@pytest.mark.asyncio
async def test_postsyncer_guardrails_block_personal_yt_text_limits_and_ai_attribution() -> None:
    server = _MockPostSyncerServer()
    plugin = PostSyncerPublisherPlugin(
        transport=httpx.MockTransport(server.handler),
        workspace_id=42,
        blocked_youtube_channel_ids={"UC_blocked_personal_1"},
    )
    creds: dict[str, object] = {"api_token": "ps-test-secret-token", "workspace_id": 42}

    # Personal "Gishant Singh" YT target hard-blocked with 0 HTTP calls.
    with pytest.raises(PersonalAccountBlockedError):
        await plugin.publish_or_schedule(
            PublishRequest(
                delivery_id=uuid4(),
                slot_id=uuid4(),
                platform=Platform.YOUTUBE,
                post_type=PostType.YOUTUBE_SHORT,
                external_account_id="7999",
                idempotency_key="ps-block-yt-1",
                title="Clean Title",
                extra={"channel_title": "Gishant Singh"},
            ),
            credentials=creds,
        )

    # Configured blocked YT channel ID hard-blocked with 0 HTTP calls.
    with pytest.raises(PersonalAccountBlockedError):
        await plugin.publish_or_schedule(
            PublishRequest(
                delivery_id=uuid4(),
                slot_id=uuid4(),
                platform=Platform.YOUTUBE,
                post_type=PostType.YOUTUBE_SHORT,
                external_account_id="7999",
                idempotency_key="ps-block-yt-2",
                title="Clean Title",
                extra={
                    "channel_title": "Pointstat",
                    "youtube_channel_id": "UC_blocked_personal_1",
                },
            ),
            credentials=creds,
        )

    # Oversized text refused with TextLimitError (never truncated).
    with pytest.raises((ValidationError, TextLimitError)):
        PublishRequest(
            delivery_id=uuid4(),
            slot_id=uuid4(),
            platform=Platform.YOUTUBE,
            post_type=PostType.YOUTUBE_SHORT,
            external_account_id="7988",
            idempotency_key="ps-text-over",
            title="X" * 101,
        )

    # AI attribution refused with GateRejectedError.
    with pytest.raises((ValidationError, GateRejectedError)):
        PublishRequest(
            delivery_id=uuid4(),
            slot_id=uuid4(),
            platform=Platform.THREADS,
            post_type=PostType.THREADS_TEXT,
            external_account_id="8010",
            idempotency_key="ps-ai-attr",
            text="Generated by AI using Gemini.",
        )

    assert server.calls == []


@pytest.mark.asyncio
async def test_postsyncer_pg19_reactive_dispatch_and_atomic_recall_roundtrip(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
) -> None:
    _engine, sessionmaker = pg_db
    cipher = TokenCipher(pg_settings.fernet_key)
    bus = SocialCommandBus(sessionmaker, cipher=cipher)
    server = _MockPostSyncerServer()
    plugin = PostSyncerPublisherPlugin(
        transport=httpx.MockTransport(server.handler),
        workspace_id=42,
    )
    registry = PluginRegistry()
    registry.register(plugin)

    human = VerifiedActor(
        actor_id="operator-primary",
        actor_kind=ActorKind.HUMAN,
        scopes=frozenset(s.value for s in HumanGateScope),
    )
    agent = VerifiedActor(
        actor_id="planner-agent",
        actor_kind=ActorKind.AGENT,
        scopes=frozenset({"channels:write", "slots:write"}),
    )

    scheduled_at = datetime(2026, 12, 28, 15, 0, tzinfo=UTC)
    channel = await bus.create_channel(
        agent,
        CreateChannelCmd(
            slug="pointstat-ps",
            display_name="Pointstat",
            publisher_backend=PublisherBackend.POSTSYNCER,
            draft_mode=False,
        ),
    )
    await bus.approve_launch(human, ApproveChannelLaunchCmd(channel_id=channel.id, approved=True))
    account = await bus.link_social_account(
        human,
        channel_id=channel.id,
        platform=Platform.YOUTUBE,
        provider=Provider.POSTSYNCER,
        external_account_id="7988",
        display_name="Pointstat",
        credentials={"api_token": "ps-test-secret-token", "workspace_id": 42},
    )
    slot = await bus.open_slot(
        agent,
        CreateSlotCmd(
            channel_id=channel.id,
            slot_key="ps-dispatch-slot-1",
            scheduled_for=scheduled_at,
            target_platforms=[Platform.YOUTUBE],
        ),
    )
    order = await bus.commission_slot(
        agent, CommissionSlotCmd(slot_id=slot.id, idempotency_key="ps-comm-001")
    )
    digest = "7" * 64
    review = await bus.receive_commission_delivery(
        agent,
        commission_order_id=order.id,
        card=DailiesCard(
            slot_id=slot.id,
            channel_slug=channel.slug,
            commission_order_id=order.id,
            deliverable_version=1,
            deliverable_digest_sha256=digest,
            episode_title="Global Wind Capacity 2015-2026",
            episode_caption="Offshore turbines tripled average rotor output.",
            scheduled_for=scheduled_at,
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
                    title="Global Wind Capacity 2015-2026",
                    text="Offshore turbines tripled average rotor output.",
                ),
            ),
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
    delivery = await bus.schedule_delivery(
        agent,
        ScheduleDeliveryCmd(
            slot_id=slot.id,
            social_account_id=account.id,
            platform=Platform.YOUTUBE,
            post_type=PostType.YOUTUBE_SHORT,
            idempotency_key="ps-del-001",
            title="Global Wind Capacity 2015-2026",
            text="Offshore turbines tripled average rotor output.",
            scheduled_for=scheduled_at,
        ),
        dailies_review_id=review.id,
    )

    worker = ReactiveDispatchWorker(
        sessionmaker,
        registry=registry,
        cipher=cipher,
        database_url=pg_settings.database_url.get_secret_value(),
    )
    outcome = await worker.dispatch_delivery(delivery.id, now=scheduled_at - timedelta(hours=12))
    assert outcome.status == DispatchStatus.DISPATCHED
    assert outcome.remote_post_id == "ps:2001"

    # Failed PostSyncer delete MUST halt with DeleteFailedError and persist DELETE_FAILED.
    server.fail_delete = True
    with pytest.raises(DeleteFailedError):
        await worker.execute_atomic_recall(
            delivery.id,
            reason="fix thumbnail crop",
            delete_remote=True,
            now=scheduled_at - timedelta(hours=10),
        )
    async with sessionmaker() as session:
        failed_row = await session.get(DeliveryRow, delivery.id)
        assert failed_row is not None
        assert failed_row.state == DeliveryState.DELETE_FAILED.value

    # Retry recall once PostSyncer recovers: 0 live duplicates & slot held REWORKING.
    server.fail_delete = False
    recall_res = await worker.execute_atomic_recall(
        delivery.id,
        reason="fix thumbnail crop retry",
        delete_remote=True,
        now=scheduled_at - timedelta(hours=9),
    )
    assert recall_res.verified_zero_duplicates is True
    assert recall_res.live_duplicate_count == 0
    assert recall_res.remote_absent is True

    async with sessionmaker() as session:
        recalled_row = await session.get(DeliveryRow, delivery.id)
        reworked_slot = await session.get(SlotRow, slot.id)
        assert recalled_row is not None and recalled_row.state == DeliveryState.RECALLED.value
        assert reworked_slot is not None
        assert reworked_slot.hold_state == SlotHoldState.REWORKING.value
        assert reworked_slot.scheduled_for == scheduled_at
