from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, cast

import jwt
import psycopg
import pytest
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from lumen_social.app.bus import SocialCommandBus
from lumen_social.domain.analytics import AnalyticsSnapshotSpec, MonthlyPnL, SunsetReason
from lumen_social.domain.channels import ChannelFormatRecipeSpec, ChannelRecipeStepSpec
from lumen_social.domain.commands import (
    ApproveChannelLaunchCmd,
    ApprovePublicReplyCmd,
    CommissionSlotCmd,
    CreateBibleVersionCmd,
    CreateChannelCmd,
    CreateCycleCmd,
    CreateSlotCmd,
    RecallDeliveryCmd,
    ScheduleDeliveryCmd,
    SubmitDailiesDecisionCmd,
    VerifiedActor,
)
from lumen_social.domain.dailies import DailiesCard, DailiesMediaAsset, PlatformPostPreview
from lumen_social.domain.types import (
    ActorKind,
    ChannelLifecycleState,
    CommentReplyStatus,
    CycleKind,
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
    QuotaExceededError,
    SlotHoldState,
)
from lumen_social.infra.auth.tokens import TokenService
from lumen_social.infra.config import Settings
from lumen_social.infra.crypto import TokenCipher
from lumen_social.infra.db.models import (
    ChannelRow,
    DeliveryRow,
    EventRow,
    SlotRow,
    SocialAccountRow,
)


def _human_actor(actor_id: str = "operator-primary", *scopes: HumanGateScope) -> VerifiedActor:
    resolved = scopes or tuple(HumanGateScope)
    return VerifiedActor(
        actor_id=actor_id,
        actor_kind=ActorKind.HUMAN,
        scopes=frozenset(s.value for s in resolved),
    )


def _agent_actor(
    actor_id: str = "planner-agent", *, spoof_human_scopes: bool = False
) -> VerifiedActor:
    scopes = (
        frozenset(s.value for s in HumanGateScope)
        if spoof_human_scopes
        else frozenset({"channels:write", "slots:write"})
    )
    return VerifiedActor(actor_id=actor_id, actor_kind=ActorKind.AGENT, scopes=scopes)


def _service_actor(
    actor_id: str = "cron-sweeper", *, spoof_human_scopes: bool = False
) -> VerifiedActor:
    scopes = (
        frozenset(s.value for s in HumanGateScope)
        if spoof_human_scopes
        else frozenset({"slots:sweep"})
    )
    return VerifiedActor(actor_id=actor_id, actor_kind=ActorKind.SYSTEM, scopes=scopes)


def _sample_card(
    *,
    slot_id: Any,
    commission_order_id: Any,
    channel_slug: str,
    scheduled_for: datetime,
    version: int = 1,
    digest: str = "a" * 64,
) -> DailiesCard:
    return DailiesCard(
        slot_id=slot_id,
        channel_slug=channel_slug,
        commission_order_id=commission_order_id,
        deliverable_version=version,
        deliverable_digest_sha256=digest,
        episode_title="Global Solar Capacity 2010-2026",
        episode_caption="Installed capacity multiplied over 25x in 16 years.",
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
                title="Global Solar Capacity 2010-2026",
                text="Installed capacity multiplied over 25x in 16 years.",
            ),
        ),
    )


def test_token_service_refuses_human_scopes_for_agent_and_service_tokens() -> None:
    secret = "unit-test-social-jwt-secret-minimum-32-chars!!"
    tokens = TokenService(secret)
    assert secret not in repr(tokens)

    with pytest.raises(ValueError, match="at least 32"):
        TokenService("short-secret")

    for scope in HumanGateScope:
        with pytest.raises(GateRejectedError):
            tokens.issue_agent_token("planner-agent", scopes=["slots:write", scope.value])
        with pytest.raises(GateRejectedError):
            tokens.issue_service_token("cron-service", scopes=[scope.value])
        with pytest.raises(GateRejectedError):
            tokens.issue_worker_token("worker-1", scopes=[scope.value])

        # Forged non-human JWT smuggling human:* scope MUST fail verify_token.
        for bad_kind in (
            ActorKind.AGENT,
            ActorKind.SYSTEM,
            ActorKind.WORKER,
            ActorKind.INTEGRATION,
        ):
            forged = jwt.encode(
                {
                    "sub": "rogue-actor",
                    "actor_id": "rogue-actor",
                    "actor_kind": bad_kind.value,
                    "scopes": [scope.value],
                    "exp": datetime.now(UTC) + timedelta(minutes=10),
                },
                secret,
                algorithm="HS256",
            )
            with pytest.raises(GateRejectedError):
                tokens.verify_token(forged)

    human_jwt = tokens.issue_human_token(
        "operator-primary",
        scopes=[s.value for s in HumanGateScope],
    )
    verified_human = tokens.verify_token(human_jwt)
    assert verified_human.actor_id == "operator-primary"
    assert verified_human.actor_kind == ActorKind.HUMAN
    for scope in HumanGateScope:
        assert verified_human.has_human_scope(scope)

    agent_jwt = tokens.issue_agent_token("planner-agent", scopes=["channels:read", "slots:write"])
    verified_agent = tokens.verify_token(agent_jwt)
    assert verified_agent.actor_kind == ActorKind.AGENT
    assert not verified_agent.has_human_scope(HumanGateScope.APPROVE_DAILIES)


@pytest.mark.asyncio
async def test_all_four_human_gates_deny_agent_service_and_strict_bools(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
) -> None:
    _engine, sessionmaker = pg_db
    cipher = TokenCipher(pg_settings.fernet_key)
    bus = SocialCommandBus(sessionmaker, cipher=cipher)
    human = _human_actor()
    agent = _agent_actor(spoof_human_scopes=True)
    service = _service_actor(spoof_human_scopes=True)
    scheduled_at = datetime(2026, 12, 22, 14, 0, tzinfo=UTC)

    channel = await bus.create_channel(
        agent,
        CreateChannelCmd(
            slug="pointstat",
            display_name="Pointstat",
            niche="data-stories",
            publisher_backend=PublisherBackend.DIRECT,
        ),
    )
    assert channel.lifecycle_state == ChannelLifecycleState.INCUBATING.value

    # Gate 1: human:approve_launch rejects AGENT, SERVICE, and non-bool.
    with pytest.raises(ValidationError):
        ApproveChannelLaunchCmd(channel_id=channel.id, approved=cast(Any, "false"))
    for non_human in (agent, service):
        with pytest.raises(GateRejectedError):
            await bus.approve_launch(
                non_human,
                ApproveChannelLaunchCmd(channel_id=channel.id, approved=True),
            )
    launched = await bus.approve_launch(
        human,
        ApproveChannelLaunchCmd(channel_id=channel.id, approved=True, note="Cleared for first 5"),
    )
    assert launched.lifecycle_state == ChannelLifecycleState.FIRST_FIVE_GATED.value
    assert launched.launch_approved_by == human.actor_id

    account = await bus.link_social_account(
        human,
        channel_id=channel.id,
        platform=Platform.YOUTUBE,
        provider=Provider.GOOGLE,
        external_account_id="UC_pointstat_live",
        display_name="Pointstat",
        credentials={"refresh_token": "secret-refresh-token"},
    )

    # Step through 5 commissioned slots to verify Gate 2 (first_five) + Gate 3 (dailies).
    for idx in range(1, 6):
        slot = await bus.open_slot(
            agent,
            CreateSlotCmd(
                channel_id=channel.id,
                slot_key=f"ep-{idx}",
                scheduled_for=scheduled_at + timedelta(days=idx),
                target_platforms=[Platform.YOUTUBE],
            ),
        )
        order = await bus.commission_slot(
            agent,
            CommissionSlotCmd(
                slot_id=slot.id,
                idempotency_key=f"comm-ep-{idx}",
                brief={"episode": idx},
            ),
        )
        review = await bus.receive_commission_delivery(
            agent,
            commission_order_id=order.id,
            card=_sample_card(
                slot_id=slot.id,
                commission_order_id=order.id,
                channel_slug=channel.slug,
                scheduled_for=slot.scheduled_for,
                digest=f"{idx:064x}",
            ),
        )

        # Gate 3: human:approve_dailies rejects AGENT, SERVICE, and non-bool.
        if idx == 1:
            with pytest.raises(ValidationError):
                SubmitDailiesDecisionCmd(
                    dailies_review_id=review.id,
                    decision=DailiesDecision.APPROVED,
                    approve_first_five=cast(Any, "true"),
                )
            for non_human in (agent, service):
                with pytest.raises(GateRejectedError):
                    await bus.approve_dailies(
                        non_human,
                        SubmitDailiesDecisionCmd(
                            dailies_review_id=review.id,
                            decision=DailiesDecision.APPROVED,
                        ),
                    )

        approved_review = await bus.approve_dailies(
            human,
            SubmitDailiesDecisionCmd(
                dailies_review_id=review.id,
                decision=DailiesDecision.APPROVED,
                note="LGTM",
            ),
        )
        assert approved_review.decision == DailiesDecision.APPROVED.value

        # Publishing is BLOCKED while FIRST_FIVE_GATED without human:approve_first_five!
        with pytest.raises(GateRejectedError, match="first-five"):
            await bus.schedule_delivery(
                agent,
                ScheduleDeliveryCmd(
                    slot_id=slot.id,
                    social_account_id=account.id,
                    platform=Platform.YOUTUBE,
                    post_type=PostType.YOUTUBE_SHORT,
                    idempotency_key=f"del-ep-{idx}-blocked",
                    title="Global Solar Capacity 2010-2026",
                ),
                dailies_review_id=review.id,
            )

        # Gate 2: human:approve_first_five rejects AGENT, SERVICE, and non-bool.
        if idx == 1:
            with pytest.raises(TypeError):
                await bus.approve_first_five(
                    human,
                    channel_id=channel.id,
                    dailies_review_id=review.id,
                    approved=cast(Any, "false"),
                )
            for non_human in (agent, service):
                with pytest.raises(GateRejectedError):
                    await bus.approve_first_five(
                        non_human,
                        channel_id=channel.id,
                        dailies_review_id=review.id,
                        approved=True,
                    )

        updated_ch, updated_rev = await bus.approve_first_five(
            human,
            channel_id=channel.id,
            dailies_review_id=review.id,
            approved=True,
            note=f"First-five publish #{idx}",
        )
        assert updated_rev.first_five_approved is True
        assert updated_ch.published_count == idx
        if idx < 5:
            assert updated_ch.lifecycle_state == ChannelLifecycleState.FIRST_FIVE_GATED.value
        else:
            assert updated_ch.lifecycle_state == ChannelLifecycleState.ACTIVE.value

        delivery = await bus.schedule_delivery(
            agent,
            ScheduleDeliveryCmd(
                slot_id=slot.id,
                social_account_id=account.id,
                platform=Platform.YOUTUBE,
                post_type=PostType.YOUTUBE_SHORT,
                idempotency_key=f"del-ep-{idx}",
                title="Global Solar Capacity 2010-2026",
            ),
            dailies_review_id=review.id,
        )
        assert delivery.state == DeliveryState.SCHEDULED.value

    # Gate 4: human:public_reply rejects AGENT/SERVICE/non-bool; queued draft stays pending.
    thread = await bus.ingest_comment_thread(
        service,
        channel_id=channel.id,
        social_account_id=account.id,
        platform=Platform.YOUTUBE,
        remote_thread_id="thread-001",
        remote_post_id="yt-vid-001",
        comment_text="Where is the source dataset?",
        author_name="curious-viewer",
    )
    queued = await bus.queue_comment_reply(
        agent,
        comment_thread_id=thread.id,
        draft_text="Data comes from Ember Global Electricity Review 2026.",
    )
    assert queued.reply_status == CommentReplyStatus.PENDING_HUMAN_APPROVAL.value
    assert queued.approved_by_actor is None

    with pytest.raises(ValidationError):
        ApprovePublicReplyCmd(
            comment_thread_id=thread.id,
            reply_text="Data comes from Ember Global Electricity Review 2026.",
            approved=cast(Any, 1),
        )
    for non_human in (agent, service):
        with pytest.raises(GateRejectedError):
            await bus.approve_comment_reply(
                non_human,
                ApprovePublicReplyCmd(
                    comment_thread_id=thread.id,
                    reply_text="Data comes from Ember Global Electricity Review 2026.",
                    approved=True,
                ),
            )

    replied = await bus.approve_comment_reply(
        human,
        ApprovePublicReplyCmd(
            comment_thread_id=thread.id,
            reply_text="Data comes from Ember Global Electricity Review 2026.",
            approved=True,
        ),
    )
    assert replied.reply_status == CommentReplyStatus.REPLIED.value
    assert replied.approved_by_actor == human.actor_id


@pytest.mark.asyncio
async def test_link_social_account_blocks_personal_youtube_and_encrypts_credentials(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
) -> None:
    _engine, sessionmaker = pg_db
    cipher = TokenCipher(pg_settings.fernet_key)
    bus = SocialCommandBus(
        sessionmaker,
        cipher=cipher,
        blocked_youtube_channel_ids={"UC_config_blocked_99"},
    )
    human = _human_actor()
    channel = await bus.create_channel(
        human,
        CreateChannelCmd(slug="spacecount", display_name="Spacecount"),
    )

    # Personal "Gishant Singh" channel MUST be refused.
    with pytest.raises(PersonalAccountBlockedError):
        await bus.link_social_account(
            human,
            channel_id=channel.id,
            platform=Platform.YOUTUBE,
            provider=Provider.GOOGLE,
            external_account_id="UC_personal_test_01",
            display_name="Gishant Singh",
            credentials={"refresh_token": "must-never-store"},
        )

    # Configured blocked YT channel ID MUST be refused.
    with pytest.raises(PersonalAccountBlockedError):
        await bus.link_social_account(
            human,
            channel_id=channel.id,
            platform=Platform.YOUTUBE,
            provider=Provider.GOOGLE,
            external_account_id="UC_config_blocked_99",
            display_name="Spacecount",
            credentials={"refresh_token": "must-never-store"},
        )

    # Strict bool on ai_disclosure_default MUST reject string "false".
    with pytest.raises(TypeError):
        await bus.link_social_account(
            human,
            channel_id=channel.id,
            platform=Platform.YOUTUBE,
            provider=Provider.GOOGLE,
            external_account_id="UC_spacecount_ok",
            display_name="Spacecount",
            credentials={"refresh_token": "tok"},
            ai_disclosure_default=cast(Any, "false"),
        )

    secret_token = "ya29.super-sensitive-oauth-refresh-token-value"
    linked = await bus.link_social_account(
        human,
        channel_id=channel.id,
        platform=Platform.YOUTUBE,
        provider=Provider.GOOGLE,
        external_account_id="UC_spacecount_ok",
        display_name="Spacecount",
        credentials={"refresh_token": secret_token},
        ai_disclosure_default=False,
    )

    async with sessionmaker() as session:
        stored = await session.get(SocialAccountRow, linked.id)
        assert stored is not None
        assert isinstance(stored.encrypted_credentials, bytes)
        assert secret_token.encode("utf-8") not in stored.encrypted_credentials
        assert json.loads(cipher.decrypt(stored.encrypted_credentials)) == {
            "refresh_token": secret_token
        }

        events = list((await session.execute(select(EventRow))).scalars().all())
        for ev in events:
            assert secret_token not in json.dumps(ev.payload_json)


@pytest.mark.asyncio
async def test_t6h_sweeper_shields_commissioned_reworking_locked_and_booked_slots(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
) -> None:
    _engine, sessionmaker = pg_db
    bus = SocialCommandBus(sessionmaker)
    human = _human_actor()
    agent = _agent_actor()
    service = _service_actor()

    now = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    channel = await bus.create_channel(
        agent,
        CreateChannelCmd(slug="cardboardcents", display_name="Cardboard Cents"),
    )
    recipe_row, steps = await bus.register_format_recipe(
        agent,
        channel_id=channel.id,
        recipe=ChannelFormatRecipeSpec(
            slug="collage-explainer",
            display_name="Collage Explainer",
            format_kind="short",
            steps=[
                ChannelRecipeStepSpec(
                    step_key="finish", studio_slug="finishing", depends_on=["gen"]
                ),
                ChannelRecipeStepSpec(step_key="gen", studio_slug="collage-gen"),
            ],
        ),
    )
    assert [s.step_key for s in steps] == ["gen", "finish"]

    entity, v1 = await bus.pin_bible_entity(
        human,
        CreateBibleVersionCmd(
            channel_id=channel.id,
            entity_kind="character",
            slug="penny",
            display_name="Penny",
            content_sha256="f" * 64,
            payload={"palette": "kraft"},
        ),
    )
    assert v1.uri == "lumen://bible/cardboardcents/character/penny@v1"
    assert entity.active_version_id == v1.id

    cycle = await bus.create_cycle(
        agent,
        CreateCycleCmd(
            channel_id=channel.id,
            cycle_kind=CycleKind.SLATE,
            title="Week 52",
            starts_at=now,
            ends_at=now + timedelta(days=7),
        ),
    )

    slot_open_soon = await bus.open_slot(
        agent,
        CreateSlotCmd(
            channel_id=channel.id,
            cycle_id=cycle.id,
            recipe_id=recipe_row.id,
            slot_key="open-soon",
            scheduled_for=now + timedelta(hours=3),
            target_platforms=[Platform.YOUTUBE],
        ),
    )
    slot_open_later = await bus.open_slot(
        agent,
        CreateSlotCmd(
            channel_id=channel.id,
            cycle_id=cycle.id,
            recipe_id=recipe_row.id,
            slot_key="open-later",
            scheduled_for=now + timedelta(hours=10),
            target_platforms=[Platform.YOUTUBE],
        ),
    )
    slot_commissioned = await bus.open_slot(
        agent,
        CreateSlotCmd(
            channel_id=channel.id,
            cycle_id=cycle.id,
            recipe_id=recipe_row.id,
            slot_key="commissioned-soon",
            scheduled_for=now + timedelta(hours=2),
            target_platforms=[Platform.YOUTUBE],
        ),
    )
    slot_reworking = await bus.open_slot(
        agent,
        CreateSlotCmd(
            channel_id=channel.id,
            cycle_id=cycle.id,
            recipe_id=recipe_row.id,
            slot_key="reworking-soon",
            scheduled_for=now + timedelta(hours=1),
            target_platforms=[Platform.YOUTUBE],
        ),
    )

    # Commission both slots; verify idempotency on commission_slot.
    c1 = await bus.commission_slot(
        agent,
        CommissionSlotCmd(slot_id=slot_commissioned.id, idempotency_key="idem-c1"),
    )
    c1_dup = await bus.commission_slot(
        agent,
        CommissionSlotCmd(slot_id=slot_commissioned.id, idempotency_key="idem-c1"),
    )
    assert c1_dup.id == c1.id

    c2 = await bus.commission_slot(
        agent,
        CommissionSlotCmd(slot_id=slot_reworking.id, idempotency_key="idem-c2"),
    )
    rev2 = await bus.receive_commission_delivery(
        agent,
        commission_order_id=c2.id,
        card=_sample_card(
            slot_id=slot_reworking.id,
            commission_order_id=c2.id,
            channel_slug=channel.slug,
            scheduled_for=slot_reworking.scheduled_for,
            digest="e" * 64,
        ),
    )
    _rev2_after, slot_reworking_after = await bus.request_dailies_changes(
        human,
        dailies_review_id=rev2.id,
        note="Tighten opening hook pacing",
    )
    assert slot_reworking_after.hold_state == SlotHoldState.REWORKING.value

    # Run T-6h sweeper: ONLY open-soon is released; commissioned & reworking stay shielded!
    released = await bus.run_t6h_sweeper(service, now=now)
    assert [s.slot_key for s in released] == ["open-soon"]

    async with sessionmaker() as session:
        s_open = await session.get(SlotRow, slot_open_soon.id)
        s_later = await session.get(SlotRow, slot_open_later.id)
        s_comm = await session.get(SlotRow, slot_commissioned.id)
        s_rework = await session.get(SlotRow, slot_reworking.id)
        assert s_open is not None and s_open.hold_state == SlotHoldState.RELEASED.value
        assert s_later is not None and s_later.hold_state == SlotHoldState.OPEN.value
        assert s_comm is not None
        assert s_comm.hold_state == SlotHoldState.COMMISSIONED.value
        assert s_comm.scheduled_for == slot_commissioned.scheduled_for
        assert s_rework is not None
        assert s_rework.hold_state == SlotHoldState.REWORKING.value
        assert s_rework.scheduled_for == slot_reworking.scheduled_for


@pytest.mark.asyncio
async def test_atomic_recall_halts_loudly_on_delete_failed_and_reworks_on_success(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
) -> None:
    _engine, sessionmaker = pg_db
    cipher = TokenCipher(pg_settings.fernet_key)
    bus = SocialCommandBus(sessionmaker, cipher=cipher)
    human = _human_actor()
    agent = _agent_actor()
    scheduled_at = datetime(2026, 12, 24, 16, 0, tzinfo=UTC)

    channel = await bus.create_channel(
        agent,
        CreateChannelCmd(
            slug="recall-demo",
            display_name="Recall Demo",
            publisher_backend=PublisherBackend.DIRECT,
        ),
    )
    await bus.approve_launch(human, ApproveChannelLaunchCmd(channel_id=channel.id, approved=True))
    account = await bus.link_social_account(
        human,
        channel_id=channel.id,
        platform=Platform.YOUTUBE,
        provider=Provider.GOOGLE,
        external_account_id="UC_recall_demo",
        display_name="Recall Demo",
        credentials={"refresh_token": "tok-recall"},
    )
    slot = await bus.open_slot(
        agent,
        CreateSlotCmd(
            channel_id=channel.id,
            slot_key="recall-slot-1",
            scheduled_for=scheduled_at,
            target_platforms=[Platform.YOUTUBE],
        ),
    )
    order = await bus.commission_slot(
        agent, CommissionSlotCmd(slot_id=slot.id, idempotency_key="comm-recall-1")
    )
    review = await bus.receive_commission_delivery(
        agent,
        commission_order_id=order.id,
        card=_sample_card(
            slot_id=slot.id,
            commission_order_id=order.id,
            channel_slug=channel.slug,
            scheduled_for=scheduled_at,
            digest="b" * 64,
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
            idempotency_key="del-recall-1",
            title="Global Solar Capacity 2010-2026",
        ),
        dailies_review_id=review.id,
    )

    # Simulate remote post ID already created upstream.
    async with sessionmaker() as session, session.begin():
        row = await session.get(DeliveryRow, delivery.id)
        assert row is not None
        row.remote_post_id = "yt_remote_777"

    async def _failing_delete(_d: DeliveryRow) -> bool:
        return False

    # Failed remote delete MUST raise DeleteFailedError and persist DELETE_FAILED loudly.
    with pytest.raises(DeleteFailedError):
        await bus.atomic_recall(
            human,
            RecallDeliveryCmd(
                delivery_id=delivery.id, reason="audio sync issue", delete_remote=True
            ),
            remote_delete_fn=_failing_delete,
        )

    async with sessionmaker() as session:
        failed_deliv = await session.get(DeliveryRow, delivery.id)
        slot_after_fail = await session.get(SlotRow, slot.id)
        assert failed_deliv is not None
        assert failed_deliv.state == DeliveryState.DELETE_FAILED.value
        assert failed_deliv.last_error is not None
        assert slot_after_fail is not None
        assert slot_after_fail.hold_state == SlotHoldState.BOOKED.value

    # Successful remote delete recalls cleanly, leaves 0 active duplicates, and holds REWORKING.
    async def _succeeding_delete(_d: DeliveryRow) -> bool:
        return True

    recalled_deliv, reworked_slot = await bus.atomic_recall(
        human,
        RecallDeliveryCmd(delivery_id=delivery.id, reason="audio sync fixed", delete_remote=True),
        remote_delete_fn=_succeeding_delete,
    )
    assert recalled_deliv.state == DeliveryState.RECALLED.value
    assert reworked_slot.hold_state == SlotHoldState.REWORKING.value
    assert reworked_slot.scheduled_for == scheduled_at

    # Replacement delivery now succeeds cleanly on the same (slot_id, platform).
    replacement = await bus.schedule_delivery(
        agent,
        ScheduleDeliveryCmd(
            slot_id=slot.id,
            social_account_id=account.id,
            platform=Platform.YOUTUBE,
            post_type=PostType.YOUTUBE_SHORT,
            idempotency_key="del-recall-2",
            title="Global Solar Capacity 2010-2026 (Fixed)",
        ),
        dailies_review_id=review.id,
    )
    assert replacement.id != delivery.id


@pytest.mark.asyncio
async def test_pt_quota_enforcement_and_sunset_evaluation_90d_and_3mo(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
) -> None:
    _engine, sessionmaker = pg_db
    bus = SocialCommandBus(sessionmaker)
    human = _human_actor()
    agent = _agent_actor()
    service = _service_actor()

    # PT quota enforcement: 2026-12-20 07:30 UTC is 2026-12-19 23:30 PT (PST).
    before_pt_midnight = datetime(2026, 12, 20, 7, 30, tzinfo=UTC)
    after_pt_midnight = datetime(2026, 12, 20, 8, 30, tzinfo=UTC)

    res1 = await bus.check_or_debit_pt_quota(
        service,
        oauth_app_key="meta-app-1",
        bucket_name="ig_publish",
        cost=50,
        debit=True,
        now=before_pt_midnight,
    )
    assert res1.bucket_date_pt == "2026-12-19"
    assert res1.used == 50
    assert res1.remaining == 0

    with pytest.raises(QuotaExceededError):
        await bus.check_or_debit_pt_quota(
            service,
            oauth_app_key="meta-app-1",
            bucket_name="ig_publish",
            cost=1,
            debit=True,
            now=before_pt_midnight,
        )

    # Next PT calendar day resets bucket cleanly; dry-run debit=False does not debit.
    dry = await bus.check_or_debit_pt_quota(
        service,
        oauth_app_key="meta-app-1",
        bucket_name="ig_publish",
        cost=1,
        debit=False,
        now=after_pt_midnight,
    )
    assert dry.bucket_date_pt == "2026-12-20"
    assert dry.used == 0
    assert dry.allowed is True

    # 90-day & 3-consecutive-loss-month sunset evaluation.
    now = datetime.now(UTC)
    ch_old = await bus.create_channel(
        agent, CreateChannelCmd(slug="stale-ch", display_name="Stale")
    )
    ch_loss = await bus.create_channel(agent, CreateChannelCmd(slug="loss-ch", display_name="Loss"))
    ch_ok = await bus.create_channel(agent, CreateChannelCmd(slug="ok-ch", display_name="Healthy"))

    for ch in (ch_old, ch_loss, ch_ok):
        await bus.approve_launch(human, ApproveChannelLaunchCmd(channel_id=ch.id, approved=True))

    # Backdate launch_approved_at for ch_old to 95 days ago.
    async with sessionmaker() as session, session.begin():
        old_row = await session.get(ChannelRow, ch_old.id)
        assert old_row is not None
        old_row.launch_approved_at = now - timedelta(days=95)

    snap = await bus.record_analytics_snapshot(
        service,
        channel_id=ch_ok.id,
        snapshot=AnalyticsSnapshotSpec(
            platform=Platform.YOUTUBE,
            remote_post_id="vid_ok_1",
            captured_at=now,
            views=50000,
            estimated_revenue_usd=Decimal("120.00"),
        ),
    )
    assert snap.views == 50000

    evals = await bus.evaluate_sunset_candidates(
        service,
        now=now,
        monetization_trending_by_channel={
            ch_old.id: False,
            ch_loss.id: True,
            ch_ok.id: True,
        },
        monthly_pnl_by_channel={
            ch_loss.id: [
                MonthlyPnL(year_month="2026-10", revenue_usd=Decimal("5"), spend_usd=Decimal("40")),
                MonthlyPnL(
                    year_month="2026-11", revenue_usd=Decimal("10"), spend_usd=Decimal("45")
                ),
                MonthlyPnL(
                    year_month="2026-12", revenue_usd=Decimal("15"), spend_usd=Decimal("50")
                ),
            ],
            ch_ok.id: [
                MonthlyPnL(
                    year_month="2026-12", revenue_usd=Decimal("120"), spend_usd=Decimal("20")
                ),
            ],
        },
    )

    assert evals[ch_old.id].recommend_sunset is True
    assert evals[ch_old.id].reason == SunsetReason.NOT_TRENDING_TOWARD_MONETIZATION_90D
    assert evals[ch_loss.id].recommend_sunset is True
    assert evals[ch_loss.id].reason == SunsetReason.THREE_CONSECUTIVE_LOSS_MONTHS
    assert evals[ch_ok.id].recommend_sunset is False

    async with sessionmaker() as session:
        r_old = await session.get(ChannelRow, ch_old.id)
        r_loss = await session.get(ChannelRow, ch_loss.id)
        r_ok = await session.get(ChannelRow, ch_ok.id)
        assert (
            r_old is not None
            and r_old.lifecycle_state == ChannelLifecycleState.SUNSET_RECOMMENDED.value
        )
        assert (
            r_loss is not None
            and r_loss.lifecycle_state == ChannelLifecycleState.SUNSET_RECOMMENDED.value
        )
        assert (
            r_ok is not None
            and r_ok.lifecycle_state == ChannelLifecycleState.FIRST_FIVE_GATED.value
        )


@pytest.mark.asyncio
async def test_outbox_events_and_live_pg_notify(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
) -> None:
    _engine, sessionmaker = pg_db
    bus = SocialCommandBus(sessionmaker)
    agent = _agent_actor()

    raw_dsn = pg_settings.database_url.get_secret_value().replace(
        "postgresql+psycopg://", "postgresql://", 1
    )
    async with await psycopg.AsyncConnection.connect(raw_dsn, autocommit=True) as listen_conn:
        await listen_conn.execute("LISTEN lumen_social_events")

        channel = await bus.create_channel(
            agent,
            CreateChannelCmd(slug="notify-demo", display_name="Notify Demo"),
            correlation_id="corr-notify-001",
        )

        received = [n async for n in listen_conn.notifies(timeout=5.0, stop_after=1)]
        assert len(received) == 1
        notify = received[0]
        assert notify.channel == "lumen_social_events"
        payload = json.loads(notify.payload)
        assert payload["event_type"] == "channel.created"
        assert payload["entity_type"] == "channel"
        assert payload["entity_id"] == str(channel.id)
        assert payload["correlation_id"] == "corr-notify-001"

    events = await bus.list_events(since_seq=0, limit=10)
    assert len(events) == 1
    assert events[0].event_type == "channel.created"
    assert events[0].seq == payload["seq"]
