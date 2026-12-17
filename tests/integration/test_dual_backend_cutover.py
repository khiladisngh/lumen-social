from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

import httpx
import pytest
from botocore.exceptions import ClientError
from lumen_pub_direct import DirectInstagramPublisher, DirectYouTubePublisher
from lumen_pub_postsyncer import PostSyncerPublisherPlugin, is_postsyncer_post_id
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from lumen_social.app.bus import SocialCommandBus
from lumen_social.domain.analytics import AnalyticsSnapshotSpec, MonthlyPnL, SunsetReason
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
    ChannelLifecycleState,
    DailiesDecision,
    DeliveryState,
    HumanGateScope,
    LumenURI,
    Platform,
    PostType,
    Provider,
    PublisherBackend,
    SlotHoldState,
)
from lumen_social.infra.config import Settings
from lumen_social.infra.crypto import TokenCipher
from lumen_social.infra.db.models import (
    ChannelRow,
    CommissionOrderRow,
    DeliveryRow,
    EventRow,
    R2TransitObjectRow,
    SlotRow,
)
from lumen_social.infra.dispatch import DispatchStatus, ReactiveDispatchWorker
from lumen_social.infra.transit import R2TransitStore
from lumen_social.sdk import PluginKind, PluginRegistry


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


def _service_actor(actor_id: str = "sunset-evaluator") -> VerifiedActor:
    return VerifiedActor(
        actor_id=actor_id,
        actor_kind=ActorKind.SYSTEM,
        scopes=frozenset({"analytics:write", "channels:evaluate"}),
    )


class _MockR2S3:
    def __init__(self, *, sig_marker: str = "CUTOVER_R2_SIG_SECRET_4040") -> None:
        self.sig_marker = sig_marker
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        self.objects[(str(kwargs["Bucket"]), str(kwargs["Key"]))] = bytes(kwargs["Body"])
        return {"ETag": "cutover-etag"}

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
            f"https://private-r2-cutover.example/{bucket}/{key}"
            f"?X-Amz-Algorithm=AWS4-HMAC-SHA256"
            f"&X-Amz-Signature={self.sig_marker}"
            f"&X-Amz-Expires={ExpiresIn}"
        )


def _make_card(
    *,
    slot_id: UUID,
    commission_order_id: UUID,
    channel_slug: str,
    scheduled_for: datetime,
    targets: tuple[PlatformPostPreview, ...],
    digest: str,
    version: int = 1,
) -> DailiesCard:
    return DailiesCard(
        slot_id=slot_id,
        channel_slug=channel_slug,
        commission_order_id=commission_order_id,
        deliverable_version=version,
        deliverable_digest_sha256=digest,
        episode_title="Global Grid Battery Economics",
        episode_caption="Primary-source storage cost curve 2010-2026.",
        scheduled_for=scheduled_for,
        assets=(
            DailiesMediaAsset(
                slot_role="video",
                uri=LumenURI.parse(f"lumen://cas/sha256/{digest}"),
                sha256=digest,
                mime_type="video/mp4",
            ),
        ),
        platform_targets=targets,
    )


@pytest.mark.asyncio
async def test_single_channel_dual_backend_cutover_drains_postsyncer_and_routes_new_to_direct(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _engine, sessionmaker = pg_db
    cipher = TokenCipher(pg_settings.fernet_key)
    bus = SocialCommandBus(sessionmaker, cipher=cipher)
    human = _human_actor()
    agent = _agent_actor()

    mock_s3 = _MockR2S3()
    r2_store = R2TransitStore(
        bucket="lumen-cutover-transit",
        s3_client=mock_s3,
        default_ttl_seconds=300,
    )

    # Mock PostSyncer state (`ps:2001`, `ps:2002`).
    ps_posts: dict[int, dict[str, Any]] = {}
    ps_next_id = 2000

    def _ps_handler(request: httpx.Request) -> httpx.Response:
        nonlocal ps_next_id
        path = request.url.path.removeprefix("/api/v1")
        if request.headers.get("Authorization") != "Bearer ps-cutover-secret":
            return httpx.Response(401, json={"error": "unauthorized"})
        if request.method == "POST" and path == "/media":
            return httpx.Response(201, json={"data": {"id": 9001}})
        if request.method == "POST" and path == "/posts":
            body = json.loads(request.content.decode("utf-8"))
            ps_next_id += 1
            pid = ps_next_id
            platform = body["accounts"][0]["platform"]
            post_obj = {
                "id": pid,
                "status": "SCHEDULED",
                "workspace_id": body["workspace_id"],
                "schedule_for": body.get("schedule_for"),
                "platforms": [
                    {
                        "platform": platform,
                        "status": "SCHEDULED",
                        "post_url": f"https://postsyncer.example/p/{pid}",
                    }
                ],
            }
            ps_posts[pid] = post_obj
            return httpx.Response(201, json={"data": post_obj})
        if request.method == "GET" and path.startswith("/posts/"):
            pid = int(path.removeprefix("/posts/"))
            post = ps_posts.get(pid)
            if post is None:
                return httpx.Response(404, json={"error": "not found"})
            return httpx.Response(200, json={"data": post})
        if request.method == "DELETE" and path.startswith("/posts/"):
            pid = int(path.removeprefix("/posts/"))
            ps_posts.pop(pid, None)
            return httpx.Response(200, json={"deleted": True})
        return httpx.Response(404, json={"error": "unhandled"})

    # Mock Direct YouTube + Direct Instagram state (`direct:yt-...`, `direct:ig-...`).
    yt_seq = 0
    ig_seq = 0
    yt_live: set[str] = set()

    def _direct_handler(request: httpx.Request) -> httpx.Response:
        nonlocal yt_seq, ig_seq
        if request.url.host == "private-r2-cutover.example" and request.method == "GET":
            return httpx.Response(200, content=b"\x00\x00\x00\x18ftypmp42cutover-clip")

        # Direct YouTube Data API v3
        if request.url.path == "/youtube/v3/channels":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "id": "UC_cutover_channel_ok",
                            "snippet": {"title": "Cutover Channel", "customUrl": "@cutover"},
                        }
                    ]
                },
            )
        if request.url.path == "/upload/youtube/v3/videos" and request.method == "POST":
            yt_seq += 1
            return httpx.Response(
                200,
                headers={"Location": f"https://upload.youtube.example/cutover/{yt_seq}"},
            )
        if request.url.host == "upload.youtube.example" and request.method == "PUT":
            vid = f"direct:yt-{yt_seq}"
            yt_live.add(vid)
            return httpx.Response(200, json={"id": vid})
        if request.url.path == "/youtube/v3/videos" and request.method == "GET":
            vid = request.url.params.get("id", "")
            if vid in yt_live:
                return httpx.Response(
                    200,
                    json={"items": [{"id": vid, "status": {"privacyStatus": "private"}}]},
                )
            return httpx.Response(200, json={"items": []})

        # Direct Instagram Graph API
        if request.url.path.endswith("/ig_cutover_acct/media") and request.method == "POST":
            ig_seq += 1
            return httpx.Response(200, json={"id": f"ig_cutover_container_{ig_seq}"})
        if "/ig_cutover_container_" in request.url.path and request.method == "GET":
            return httpx.Response(200, json={"status_code": "FINISHED"})
        if request.url.path.endswith("/ig_cutover_acct/media_publish") and request.method == "POST":
            return httpx.Response(200, json={"id": f"direct:ig-{ig_seq}"})
        return httpx.Response(404)

    # Discover REAL workspace plugins through entry points and inject mock transports only.
    registry = PluginRegistry.discover()
    ps_plugin = registry.get(PluginKind.PUBLISHER, "postsyncer")
    yt_plugin = registry.get(PluginKind.PUBLISHER, "direct-youtube")
    ig_plugin = registry.get(PluginKind.PUBLISHER, "direct-instagram")
    assert isinstance(ps_plugin, PostSyncerPublisherPlugin)
    assert isinstance(yt_plugin, DirectYouTubePublisher)
    assert isinstance(ig_plugin, DirectInstagramPublisher)

    monkeypatch.setattr(ps_plugin, "_transport", httpx.MockTransport(_ps_handler))
    monkeypatch.setattr(ps_plugin, "_default_workspace_id", 42)
    direct_transport = httpx.MockTransport(_direct_handler)
    monkeypatch.setattr(yt_plugin, "_transport", direct_transport)
    monkeypatch.setattr(ig_plugin, "_transport", direct_transport)
    monkeypatch.setattr(ig_plugin, "_poll_interval", 0.0)

    worker = ReactiveDispatchWorker(
        sessionmaker,
        registry=registry,
        cipher=cipher,
        transit_store=r2_store,
    )

    now = datetime(2026, 12, 24, 15, 0, tzinfo=UTC)
    clip_path = tmp_path / "cutover_short.mp4"
    clip_path.write_bytes(b"\x00\x00\x00\x18ftypmp42cutover-clip")

    # Single channel starts on POSTSYNCER (draft_mode=False).
    channel = await bus.create_channel(
        agent,
        CreateChannelCmd(
            slug="cutover-channel",
            display_name="Cutover Channel",
            publisher_backend=PublisherBackend.POSTSYNCER,
            draft_mode=False,
        ),
    )
    await bus.approve_launch(human, ApproveChannelLaunchCmd(channel_id=channel.id, approved=True))

    yt_account = await bus.link_social_account(
        human,
        channel_id=channel.id,
        platform=Platform.YOUTUBE,
        provider=Provider.GOOGLE,
        external_account_id="UC_cutover_channel_ok",
        display_name="Cutover Channel",
        oauth_app_key="google-cutover",
        credentials={
            "api_token": "ps-cutover-secret",
            "workspace_id": 42,
            "access_token": "yt-direct-access-token",
        },
    )
    await bus.link_social_account(
        human,
        channel_id=channel.id,
        platform=Platform.INSTAGRAM,
        provider=Provider.META,
        external_account_id="ig_cutover_acct",
        display_name="Cutover Channel IG",
        oauth_app_key="meta-cutover",
        credentials={
            "api_token": "ps-cutover-secret",
            "workspace_id": 42,
            "access_token": "ig-direct-access-token",
        },
    )

    # 1. Pre-cutover Slot 1: booked and dispatched under PostSyncer (`ps:2001`).
    slot_1 = await bus.open_slot(
        agent,
        CreateSlotCmd(
            channel_id=channel.id,
            slot_key="slot-ps-booked-1",
            scheduled_for=now + timedelta(hours=10),
            target_platforms=[Platform.YOUTUBE],
        ),
    )
    order_1 = await bus.commission_slot(
        agent, CommissionSlotCmd(slot_id=slot_1.id, idempotency_key="comm-cutover-1")
    )
    review_1 = await bus.receive_commission_delivery(
        agent,
        commission_order_id=order_1.id,
        card=_make_card(
            slot_id=slot_1.id,
            commission_order_id=order_1.id,
            channel_slug=channel.slug,
            scheduled_for=slot_1.scheduled_for,
            targets=(
                PlatformPostPreview(
                    platform=Platform.YOUTUBE,
                    post_type=PostType.YOUTUBE_SHORT,
                    title="Grid Batteries Ep 1",
                    text="Booked under PostSyncer.",
                ),
            ),
            digest="1" * 64,
        ),
    )
    await bus.approve_dailies(
        human,
        SubmitDailiesDecisionCmd(
            dailies_review_id=review_1.id,
            decision=DailiesDecision.APPROVED,
            approve_first_five=True,
        ),
    )
    outcomes_1 = await worker.drain_outbox(now=now)
    dispatched_1 = [o for o in outcomes_1 if o.status == DispatchStatus.DISPATCHED]
    assert len(dispatched_1) == 1
    assert dispatched_1[0].remote_post_id == "ps:2001"
    assert is_postsyncer_post_id(dispatched_1[0].remote_post_id)

    # 2. Pre-cutover Slot 2: scheduled under PostSyncer, queued to drain AFTER channel cutover.
    slot_2 = await bus.open_slot(
        agent,
        CreateSlotCmd(
            channel_id=channel.id,
            slot_key="slot-ps-drain-2",
            scheduled_for=now + timedelta(hours=14),
            target_platforms=[Platform.YOUTUBE],
        ),
    )
    order_2 = await bus.commission_slot(
        agent, CommissionSlotCmd(slot_id=slot_2.id, idempotency_key="comm-cutover-2")
    )
    review_2 = await bus.receive_commission_delivery(
        agent,
        commission_order_id=order_2.id,
        card=_make_card(
            slot_id=slot_2.id,
            commission_order_id=order_2.id,
            channel_slug=channel.slug,
            scheduled_for=slot_2.scheduled_for,
            targets=(
                PlatformPostPreview(
                    platform=Platform.YOUTUBE,
                    post_type=PostType.YOUTUBE_SHORT,
                    title="Grid Batteries Ep 2",
                    text="Queued under PostSyncer before cutover.",
                ),
            ),
            digest="2" * 64,
        ),
    )
    await bus.approve_dailies(
        human,
        SubmitDailiesDecisionCmd(
            dailies_review_id=review_2.id,
            decision=DailiesDecision.APPROVED,
            approve_first_five=True,
        ),
    )
    ps_pending_delivery = await bus.schedule_delivery(
        agent,
        ScheduleDeliveryCmd(
            slot_id=slot_2.id,
            social_account_id=yt_account.id,
            platform=Platform.YOUTUBE,
            post_type=PostType.YOUTUBE_SHORT,
            idempotency_key="del-ps-drain-2",
            title="Grid Batteries Ep 2",
            text="Queued under PostSyncer before cutover.",
        ),
        dailies_review_id=review_2.id,
        publisher_backend=PublisherBackend.POSTSYNCER,
    )
    assert ps_pending_delivery.publisher_backend == PublisherBackend.POSTSYNCER.value

    # 3. Cut over the single channel to DIRECT while Slot 1 (`ps:2001`) & Slot 2 (pending PS) exist.
    async with sessionmaker() as session, session.begin():
        ch_row = await session.get(ChannelRow, channel.id)
        assert ch_row is not None
        ch_row.publisher_backend = PublisherBackend.DIRECT.value

    # 4. Newly approved Slot 3 under DIRECT routes cleanly to `direct-youtube` + `direct-instagram`!
    slot_3 = await bus.open_slot(
        agent,
        CreateSlotCmd(
            channel_id=channel.id,
            slot_key="slot-direct-new-3",
            scheduled_for=now + timedelta(hours=20),
            target_platforms=[Platform.YOUTUBE, Platform.INSTAGRAM],
        ),
    )
    async with sessionmaker() as session, session.begin():
        slot3_row = await session.get(SlotRow, slot_3.id)
        assert slot3_row is not None
        slot3_row.metadata_json = {"local_media_paths": [str(clip_path)]}

    order_3 = await bus.commission_slot(
        agent, CommissionSlotCmd(slot_id=slot_3.id, idempotency_key="comm-cutover-3")
    )
    review_3 = await bus.receive_commission_delivery(
        agent,
        commission_order_id=order_3.id,
        card=_make_card(
            slot_id=slot_3.id,
            commission_order_id=order_3.id,
            channel_slug=channel.slug,
            scheduled_for=slot_3.scheduled_for,
            targets=(
                PlatformPostPreview(
                    platform=Platform.YOUTUBE,
                    post_type=PostType.YOUTUBE_SHORT,
                    title="Grid Batteries Ep 3",
                    text="Dispatched directly after cutover.",
                ),
                PlatformPostPreview(
                    platform=Platform.INSTAGRAM,
                    post_type=PostType.INSTAGRAM_REEL,
                    text="Direct IG Reel via ephemeral R2 transit.",
                ),
            ),
            digest="3" * 64,
        ),
    )
    await bus.approve_dailies(
        human,
        SubmitDailiesDecisionCmd(
            dailies_review_id=review_3.id,
            decision=DailiesDecision.APPROVED,
            approve_first_five=True,
        ),
    )

    # Single outbox drain executes BOTH:
    # - pre-existing Slot 2 pending delivery via PostSyncer (`ps:2002`)
    # - newly approved Slot 3 deliveries via Direct YT (`direct:yt-1`) + Direct IG (`direct:ig-1`)!
    mixed_outcomes = await worker.drain_outbox(now=now)
    dispatched_mixed = [o for o in mixed_outcomes if o.status == DispatchStatus.DISPATCHED]
    by_slot_platform = {(o.slot_id, o.platform): o for o in dispatched_mixed}
    assert by_slot_platform[(slot_2.id, Platform.YOUTUBE)].remote_post_id == "ps:2002"
    assert by_slot_platform[(slot_3.id, Platform.YOUTUBE)].remote_post_id == "direct:yt-1"
    assert by_slot_platform[(slot_3.id, Platform.INSTAGRAM)].remote_post_id == "direct:ig-1"

    # R2 transit rows from Direct dispatch were immediately cleaned up.
    async with sessionmaker() as session:
        r2_rows = list((await session.execute(select(R2TransitObjectRow))).scalars().all())
        assert len(r2_rows) == 2
        assert all(row.deleted_at is not None for row in r2_rows)
        assert all(r2_store.object_exists(row.r2_key) is False for row in r2_rows)

    # 5. Partial unique index prevents cross-backend double-booking in BOTH directions!
    with pytest.raises(IntegrityError):
        await bus.schedule_delivery(
            agent,
            ScheduleDeliveryCmd(
                slot_id=slot_2.id,
                social_account_id=yt_account.id,
                platform=Platform.YOUTUBE,
                post_type=PostType.YOUTUBE_SHORT,
                idempotency_key="del-double-book-direct-on-ps-slot",
                title="Must fail cross-backend double-book",
            ),
            dailies_review_id=review_2.id,
            publisher_backend=PublisherBackend.DIRECT,
        )

    with pytest.raises(IntegrityError):
        await bus.schedule_delivery(
            agent,
            ScheduleDeliveryCmd(
                slot_id=slot_3.id,
                social_account_id=yt_account.id,
                platform=Platform.YOUTUBE,
                post_type=PostType.YOUTUBE_SHORT,
                idempotency_key="del-double-book-ps-on-direct-slot",
                title="Must fail cross-backend double-book",
            ),
            dailies_review_id=review_3.id,
            publisher_backend=PublisherBackend.POSTSYNCER,
        )

    # 6. Pre-existing `ps:2001` on Slot 1 can be recalled cleanly under PostSyncer even after
    #    channel cutover, then replaced cleanly under DIRECT (`direct:yt-2`) with 0 duplicates!
    ps_delivery_1_id = dispatched_1[0].delivery_id
    assert ps_delivery_1_id is not None
    recalled = await worker.execute_atomic_recall(
        ps_delivery_1_id,
        reason="Cutover replacement onto direct YouTube",
        delete_remote=True,
        now=now,
    )
    assert recalled.verified_zero_duplicates is True
    assert recalled.remote_absent is True
    assert 2001 not in ps_posts

    async with sessionmaker() as session:
        slot1_reworking = await session.get(SlotRow, slot_1.id)
        assert slot1_reworking is not None
        assert slot1_reworking.hold_state == SlotHoldState.REWORKING.value

    replacement = await bus.schedule_delivery(
        agent,
        ScheduleDeliveryCmd(
            slot_id=slot_1.id,
            social_account_id=yt_account.id,
            platform=Platform.YOUTUBE,
            post_type=PostType.YOUTUBE_SHORT,
            idempotency_key="del-slot-1-cutover-direct",
            title="Grid Batteries Ep 1 (Direct)",
            text="Replaced under direct backend after verified PostSyncer recall.",
        ),
        dailies_review_id=review_1.id,
    )
    assert replacement.publisher_backend == PublisherBackend.DIRECT.value
    async with sessionmaker() as session, session.begin():
        rep_row = await session.get(DeliveryRow, replacement.id)
        assert rep_row is not None
        rep_row.payload_json = {**rep_row.payload_json, "local_media_paths": [str(clip_path)]}

    rep_outcome = await worker.dispatch_delivery(replacement.id, now=now)
    assert rep_outcome.status == DispatchStatus.DISPATCHED
    assert rep_outcome.remote_post_id == "direct:yt-2"

    async with sessionmaker() as session:
        slot1_booked = await session.get(SlotRow, slot_1.id)
        assert slot1_booked is not None
        assert slot1_booked.hold_state == SlotHoldState.BOOKED.value
        slot1_deliveries = list(
            (
                await session.execute(
                    select(DeliveryRow)
                    .where(DeliveryRow.slot_id == slot_1.id)
                    .order_by(DeliveryRow.created_at.asc())
                )
            )
            .scalars()
            .all()
        )
        assert [(d.publisher_backend, d.state, d.remote_post_id) for d in slot1_deliveries] == [
            (PublisherBackend.POSTSYNCER.value, DeliveryState.RECALLED.value, "ps:2001"),
            (PublisherBackend.DIRECT.value, DeliveryState.SCHEDULED.value, "direct:yt-2"),
        ]


@pytest.mark.asyncio
async def test_evaluate_sunset_candidates_90d_3mo_loss_and_healthy_db_pnl(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
) -> None:
    _engine, sessionmaker = pg_db
    bus = SocialCommandBus(sessionmaker)
    human = _human_actor()
    agent = _agent_actor()
    service = _service_actor()

    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)

    ch_90d = await bus.create_channel(
        agent, CreateChannelCmd(slug="sunset-90d", display_name="Stale 90d")
    )
    ch_3mo_db = await bus.create_channel(
        agent, CreateChannelCmd(slug="sunset-3mo-db", display_name="Three Loss Months DB")
    )
    ch_both = await bus.create_channel(
        agent, CreateChannelCmd(slug="sunset-both", display_name="Stale And Losing")
    )
    ch_healthy = await bus.create_channel(
        agent, CreateChannelCmd(slug="healthy-profit", display_name="Healthy Profitable")
    )
    ch_early = await bus.create_channel(
        agent, CreateChannelCmd(slug="early-channel", display_name="Early 60d Channel")
    )

    for ch in (ch_90d, ch_3mo_db, ch_both, ch_healthy, ch_early):
        await bus.approve_launch(human, ApproveChannelLaunchCmd(channel_id=ch.id, approved=True))

    # Backdate channel launch timestamps and graduate ch_healthy to ACTIVE.
    async with sessionmaker() as session, session.begin():
        row_90d = await session.get(ChannelRow, ch_90d.id)
        row_3mo = await session.get(ChannelRow, ch_3mo_db.id)
        row_both = await session.get(ChannelRow, ch_both.id)
        row_healthy = await session.get(ChannelRow, ch_healthy.id)
        row_early = await session.get(ChannelRow, ch_early.id)
        assert row_90d and row_3mo and row_both and row_healthy and row_early

        row_90d.launch_approved_at = now - timedelta(days=95)
        row_90d.metadata_json = {"trending_toward_monetization": False}

        row_3mo.launch_approved_at = now - timedelta(days=45)
        row_3mo.metadata_json = {"trending_toward_monetization": True}

        row_both.launch_approved_at = now - timedelta(days=105)
        row_both.metadata_json = {"trending_toward_monetization": False}

        row_healthy.launch_approved_at = now - timedelta(days=130)
        row_healthy.lifecycle_state = ChannelLifecycleState.ACTIVE.value
        row_healthy.published_count = 12
        row_healthy.metadata_json = {"trending_toward_monetization": True}

        row_early.launch_approved_at = now - timedelta(days=60)
        row_early.metadata_json = {"trending_toward_monetization": False}

    # Seed real PG19 monthly CommissionOrderRow spend vs AnalyticsSnapshotRow revenue for
    # `ch_3mo_db` (3 consecutive loss months) and `ch_healthy` (3 profitable months).
    month_dates = (
        datetime(2026, 10, 15, 12, 0, tzinfo=UTC),
        datetime(2026, 11, 15, 12, 0, tzinfo=UTC),
        datetime(2026, 12, 15, 12, 0, tzinfo=UTC),
    )
    for idx, dt in enumerate(month_dates, start=1):
        # Loss channel: $40 spend vs $10 revenue each month.
        loss_slot = await bus.open_slot(
            agent,
            CreateSlotCmd(
                channel_id=ch_3mo_db.id,
                slot_key=f"loss-m{idx}",
                scheduled_for=dt,
                target_platforms=[Platform.YOUTUBE],
            ),
        )
        loss_order = await bus.commission_slot(
            agent,
            CommissionSlotCmd(slot_id=loss_slot.id, idempotency_key=f"comm-loss-m{idx}"),
        )
        async with sessionmaker() as session, session.begin():
            o_row = await session.get(CommissionOrderRow, loss_order.id)
            assert o_row is not None
            o_row.cost_usd = Decimal("40.00")
            o_row.created_at = dt
        await bus.record_analytics_snapshot(
            service,
            channel_id=ch_3mo_db.id,
            snapshot=AnalyticsSnapshotSpec(
                platform=Platform.YOUTUBE,
                remote_post_id=f"vid-loss-{idx}",
                captured_at=dt,
                views=2500,
                estimated_revenue_usd=Decimal("10.00"),
            ),
        )

        # Healthy channel: $20 spend vs $150 revenue each month.
        ok_slot = await bus.open_slot(
            agent,
            CreateSlotCmd(
                channel_id=ch_healthy.id,
                slot_key=f"ok-m{idx}",
                scheduled_for=dt,
                target_platforms=[Platform.YOUTUBE],
            ),
        )
        ok_order = await bus.commission_slot(
            agent,
            CommissionSlotCmd(slot_id=ok_slot.id, idempotency_key=f"comm-ok-m{idx}"),
        )
        async with sessionmaker() as session, session.begin():
            o_row = await session.get(CommissionOrderRow, ok_order.id)
            assert o_row is not None
            o_row.cost_usd = Decimal("20.00")
            o_row.created_at = dt
        await bus.record_analytics_snapshot(
            service,
            channel_id=ch_healthy.id,
            snapshot=AnalyticsSnapshotSpec(
                platform=Platform.YOUTUBE,
                remote_post_id=f"vid-ok-{idx}",
                captured_at=dt,
                views=120000,
                estimated_revenue_usd=Decimal("150.00"),
            ),
        )

    evaluations = await bus.evaluate_sunset_candidates(
        service,
        now=now,
        monthly_pnl_by_channel={
            ch_both.id: [
                MonthlyPnL(year_month="2026-10", revenue_usd=Decimal("5"), spend_usd=Decimal("30")),
                MonthlyPnL(year_month="2026-11", revenue_usd=Decimal("8"), spend_usd=Decimal("30")),
                MonthlyPnL(year_month="2026-12", revenue_usd=Decimal("9"), spend_usd=Decimal("30")),
            ],
            ch_early.id: [
                MonthlyPnL(year_month="2026-11", revenue_usd=Decimal("5"), spend_usd=Decimal("20")),
                MonthlyPnL(year_month="2026-12", revenue_usd=Decimal("8"), spend_usd=Decimal("20")),
            ],
        },
    )

    assert evaluations[ch_90d.id].recommend_sunset is True
    assert evaluations[ch_90d.id].reason == SunsetReason.NOT_TRENDING_TOWARD_MONETIZATION_90D

    assert evaluations[ch_3mo_db.id].recommend_sunset is True
    assert evaluations[ch_3mo_db.id].reason == SunsetReason.THREE_CONSECUTIVE_LOSS_MONTHS
    assert evaluations[ch_3mo_db.id].consecutive_loss_months == 3

    assert evaluations[ch_both.id].recommend_sunset is True
    assert evaluations[ch_both.id].reason == SunsetReason.BOTH

    assert evaluations[ch_healthy.id].recommend_sunset is False
    assert evaluations[ch_healthy.id].reason == SunsetReason.NONE
    assert evaluations[ch_healthy.id].consecutive_loss_months == 0

    assert evaluations[ch_early.id].recommend_sunset is False
    assert evaluations[ch_early.id].reason == SunsetReason.NONE
    assert evaluations[ch_early.id].consecutive_loss_months == 2

    async with sessionmaker() as session:
        states: dict[UUID, str] = {}
        for cid in (ch_90d.id, ch_3mo_db.id, ch_both.id, ch_healthy.id, ch_early.id):
            row = await session.get(ChannelRow, cid)
            assert row is not None
            states[cid] = row.lifecycle_state
        assert states == {
            ch_90d.id: ChannelLifecycleState.SUNSET_RECOMMENDED.value,
            ch_3mo_db.id: ChannelLifecycleState.SUNSET_RECOMMENDED.value,
            ch_both.id: ChannelLifecycleState.SUNSET_RECOMMENDED.value,
            ch_healthy.id: ChannelLifecycleState.ACTIVE.value,
            ch_early.id: ChannelLifecycleState.FIRST_FIVE_GATED.value,
        }

        sunset_events = list(
            (
                await session.execute(
                    select(EventRow).where(EventRow.event_type == "channel.sunset_recommended")
                )
            )
            .scalars()
            .all()
        )
        assert {ev.entity_id for ev in sunset_events} == {ch_90d.id, ch_3mo_db.id, ch_both.id}
