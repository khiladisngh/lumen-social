from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from lumen_social.domain.analytics import (
    AnalyticsSnapshotSpec,
    MonthlyPnL,
    SunsetEvaluation,
    evaluate_channel_sunset,
)
from lumen_social.domain.channels import (
    FIRST_FIVE_PUBLISH_THRESHOLD,
    BibleVersionSpec,
    ChannelFormatRecipeSpec,
    assert_channel_can_publish,
    assert_channel_transition,
    next_lifecycle_after_publish,
    validate_format_recipe_steps,
)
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
    assert_human_gate,
)
from lumen_social.domain.dailies import (
    DailiesCard,
    assert_dailies_decision_transition,
    validate_dailies_card,
)
from lumen_social.domain.publishing import (
    QuotaCheckResult,
    assert_pacific_quota,
    assert_remote_delete_succeeded,
    assert_safe_youtube_target,
    current_pt_date,
)
from lumen_social.domain.slots import (
    HOLD_STATES_SHIELDED_FROM_T6H,
    T6H_RELEASE_CUTOFF,
    assert_slot_can_auto_release,
    assert_slot_transition,
    can_auto_release_slot,
)
from lumen_social.domain.types import (
    ChannelLifecycleError,
    ChannelLifecycleState,
    CommentReplyStatus,
    CommissionOrderStatus,
    DailiesDecision,
    DeleteFailedError,
    DeliveryState,
    GateRejectedError,
    HumanGateScope,
    LumenURI,
    Platform,
    Provider,
    PublisherBackend,
    SlotHoldState,
    assert_clean_public_text,
    require_strict_bool,
)
from lumen_social.infra.crypto import TokenCipher
from lumen_social.infra.db.models import (
    AnalyticsSnapshotRow,
    BibleEntityRow,
    BibleVersionRow,
    ChannelFormatRecipeRow,
    ChannelRecipeStepRow,
    ChannelRow,
    CommentThreadRow,
    CommissionOrderRow,
    CycleRow,
    DailiesReviewRow,
    DeliveryRow,
    EventRow,
    QuotaBucketRow,
    SlotRow,
    SocialAccountRow,
    utcnow,
)
from lumen_social.infra.db.repositories import UnitOfWork

_SUNSET_ELIGIBLE_STATES = frozenset(
    {
        ChannelLifecycleState.FIRST_FIVE_GATED.value,
        ChannelLifecycleState.ACTIVE.value,
        ChannelLifecycleState.PAUSED.value,
        ChannelLifecycleState.SUNSET_RECOMMENDED.value,
    }
)


class SocialCommandBus:
    """Single ACID command bus backing REST, SSE, FastMCP /mcp, and Typer CLI surfaces."""

    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        *,
        cipher: TokenCipher | None = None,
        blocked_youtube_channel_ids: Iterable[str] = (),
        extra_blocked_youtube_titles: Iterable[str] = (),
    ) -> None:
        self._sessionmaker = sessionmaker
        self._cipher = cipher
        self._blocked_yt_ids = frozenset(
            item.strip() for item in blocked_youtube_channel_ids if item.strip()
        )
        self._extra_blocked_yt_titles = tuple(
            item.strip() for item in extra_blocked_youtube_titles if item.strip()
        )

    # ------------------------------------------------------------------
    # Read helpers
    # ------------------------------------------------------------------

    async def list_channels(self) -> list[ChannelRow]:
        async with UnitOfWork(self._sessionmaker) as uow:
            return await uow.channels.list_channels()

    async def get_channel(self, channel_id: UUID) -> ChannelRow | None:
        async with UnitOfWork(self._sessionmaker) as uow:
            return await uow.channels.get(channel_id)

    async def get_channel_by_slug(self, slug: str) -> ChannelRow | None:
        async with UnitOfWork(self._sessionmaker) as uow:
            return await uow.channels.get_by_slug(slug)

    async def list_events(self, *, since_seq: int = 0, limit: int = 100) -> list[EventRow]:
        async with UnitOfWork(self._sessionmaker) as uow:
            return await uow.events.list_after(since_seq, limit=limit)

    # ------------------------------------------------------------------
    # Channels, Format Recipes & Creative Bibles
    # ------------------------------------------------------------------

    async def create_channel(
        self,
        actor: VerifiedActor,
        cmd: CreateChannelCmd,
        *,
        correlation_id: str | None = None,
    ) -> ChannelRow:
        ai_disc = require_strict_bool(cmd.ai_disclosure_default, field="ai_disclosure_default")
        draft = require_strict_bool(cmd.draft_mode, field="draft_mode")
        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            existing = await uow.channels.get_by_slug(cmd.slug)
            if existing is not None:
                raise ValueError(f"Channel slug {cmd.slug!r} already exists")
            channel = await uow.channels.create(
                slug=cmd.slug,
                display_name=cmd.display_name,
                niche=cmd.niche,
                timezone=cmd.timezone,
                lifecycle_state=ChannelLifecycleState.INCUBATING,
                publisher_backend=cmd.publisher_backend,
                ai_disclosure_default=ai_disc,
                draft_mode=draft,
            )
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type="channel.created",
                entity_type="channel",
                entity_id=channel.id,
                payload={
                    "slug": channel.slug,
                    "lifecycle_state": channel.lifecycle_state,
                    "publisher_backend": channel.publisher_backend,
                },
            )
            await uow.commit()
            return channel

    async def submit_channel_for_launch(
        self,
        actor: VerifiedActor,
        channel_id: UUID,
        *,
        correlation_id: str | None = None,
    ) -> ChannelRow:
        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            channel = await uow.session.get(ChannelRow, channel_id, with_for_update=True)
            if channel is None:
                raise LookupError(f"Unknown channel {channel_id}")
            current = ChannelLifecycleState(channel.lifecycle_state)
            target = assert_channel_transition(
                current, ChannelLifecycleState.LAUNCH_PENDING_APPROVAL
            )
            channel.lifecycle_state = target.value
            channel.updated_at = utcnow()
            await uow.session.flush()
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type="channel.launch_requested",
                entity_type="channel",
                entity_id=channel.id,
                payload={"slug": channel.slug, "lifecycle_state": channel.lifecycle_state},
            )
            await uow.commit()
            return channel

    async def register_format_recipe(
        self,
        actor: VerifiedActor,
        *,
        channel_id: UUID,
        recipe: ChannelFormatRecipeSpec,
        config_json: dict[str, Any] | None = None,
        correlation_id: str | None = None,
    ) -> tuple[ChannelFormatRecipeRow, list[ChannelRecipeStepRow]]:
        ordered_steps = validate_format_recipe_steps(recipe.steps)
        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            channel = await uow.channels.get(channel_id)
            if channel is None:
                raise LookupError(f"Unknown channel {channel_id}")
            recipe_row = await uow.channels.create_format_recipe(
                channel_id=channel.id,
                slug=recipe.slug,
                display_name=recipe.display_name,
                format_kind=recipe.format_kind,
                version_num=recipe.version_num,
                config_json=config_json,
            )
            step_rows: list[ChannelRecipeStepRow] = []
            for order_idx, step in enumerate(ordered_steps, start=1):
                step_row = await uow.channels.add_recipe_step(
                    recipe_id=recipe_row.id,
                    step_key=step.step_key,
                    step_order=order_idx,
                    studio_slug=step.studio_slug,
                    studio_rev_num=step.studio_rev_num,
                    depends_on=step.depends_on,
                    overrides_json=dict(step.overrides),
                )
                step_rows.append(step_row)
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type="channel.format_recipe_registered",
                entity_type="channel_format_recipe",
                entity_id=recipe_row.id,
                payload={
                    "channel_id": str(channel.id),
                    "slug": recipe_row.slug,
                    "version_num": recipe_row.version_num,
                    "step_count": len(step_rows),
                },
            )
            await uow.commit()
            return recipe_row, step_rows

    async def pin_bible_entity(
        self,
        actor: VerifiedActor,
        cmd: CreateBibleVersionCmd,
        *,
        correlation_id: str | None = None,
    ) -> tuple[BibleEntityRow, BibleVersionRow]:
        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            channel = await uow.channels.get(cmd.channel_id)
            if channel is None:
                raise LookupError(f"Unknown channel {cmd.channel_id}")
            entity = await uow.bibles.get_entity(channel.id, cmd.entity_kind, cmd.slug)
            if entity is None:
                entity = await uow.bibles.create_entity(
                    channel_id=channel.id,
                    entity_kind=cmd.entity_kind,
                    slug=cmd.slug,
                    display_name=cmd.display_name,
                )
            next_ver = await uow.bibles.next_version_num(entity.id)
            raw_uri = f"lumen://bible/{channel.slug}/{cmd.entity_kind}/{cmd.slug}@v{next_ver}"
            parsed_uri = LumenURI.parse(raw_uri)
            validated = BibleVersionSpec(
                version_num=next_ver,
                uri=parsed_uri,
                content_sha256=cmd.content_sha256,
                payload=dict(cmd.payload),
            )
            version_row = await uow.bibles.create_version(
                entity_id=entity.id,
                version_num=validated.version_num,
                uri=validated.uri.raw,
                content_sha256=validated.content_sha256,
                payload_json=dict(validated.payload),
                created_by_actor=actor.actor_id,
            )
            await uow.bibles.set_active_version(entity.id, version_row.id)
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type="bible.entity_pinned",
                entity_type="bible_entity",
                entity_id=entity.id,
                payload={
                    "channel_id": str(channel.id),
                    "uri": version_row.uri,
                    "version_num": version_row.version_num,
                    "content_sha256": version_row.content_sha256,
                },
            )
            await uow.commit()
            return entity, version_row

    # ------------------------------------------------------------------
    # Cycles, Open Slots & T-6h Sweeper
    # ------------------------------------------------------------------

    async def create_cycle(
        self,
        actor: VerifiedActor,
        cmd: CreateCycleCmd,
        *,
        correlation_id: str | None = None,
    ) -> CycleRow:
        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            channel = await uow.channels.get(cmd.channel_id)
            if channel is None:
                raise LookupError(f"Unknown channel {cmd.channel_id}")
            cycle = await uow.slots.create_cycle(
                channel_id=channel.id,
                cycle_kind=cmd.cycle_kind,
                title=cmd.title,
                starts_at=cmd.starts_at,
                ends_at=cmd.ends_at,
            )
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type="cycle.created",
                entity_type="cycle",
                entity_id=cycle.id,
                payload={
                    "channel_id": str(channel.id),
                    "cycle_kind": cycle.cycle_kind,
                    "title": cycle.title,
                },
            )
            await uow.commit()
            return cycle

    async def open_slot(
        self,
        actor: VerifiedActor,
        cmd: CreateSlotCmd,
        *,
        correlation_id: str | None = None,
    ) -> SlotRow:
        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            channel = await uow.channels.get(cmd.channel_id)
            if channel is None:
                raise LookupError(f"Unknown channel {cmd.channel_id}")
            if cmd.cycle_id is not None:
                cycle = await uow.session.get(CycleRow, cmd.cycle_id)
                if cycle is None or cycle.channel_id != channel.id:
                    raise LookupError(f"Unknown cycle {cmd.cycle_id} for channel {channel.id}")
            if cmd.recipe_id is not None:
                recipe = await uow.session.get(ChannelFormatRecipeRow, cmd.recipe_id)
                if recipe is None or recipe.channel_id != channel.id:
                    raise LookupError(
                        f"Unknown format recipe {cmd.recipe_id} for channel {channel.id}"
                    )
            slot = await uow.slots.create_slot(
                channel_id=channel.id,
                cycle_id=cmd.cycle_id,
                recipe_id=cmd.recipe_id,
                slot_key=cmd.slot_key,
                scheduled_for=cmd.scheduled_for,
                target_platforms=cmd.target_platforms,
                hold_state=SlotHoldState.OPEN,
            )
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type="slot.opened",
                entity_type="slot",
                entity_id=slot.id,
                payload={
                    "channel_id": str(channel.id),
                    "slot_key": slot.slot_key,
                    "scheduled_for": slot.scheduled_for.isoformat(),
                },
            )
            await uow.commit()
            return slot

    async def run_t6h_sweeper(
        self,
        actor: VerifiedActor,
        *,
        now: datetime | None = None,
        correlation_id: str | None = None,
    ) -> list[SlotRow]:
        current_time = now or utcnow()
        if current_time.tzinfo is None or current_time.utcoffset() is None:
            raise ValueError("now must be timezone-aware")
        cutoff = current_time + T6H_RELEASE_CUTOFF
        corr = correlation_id or str(uuid4())
        released: list[SlotRow] = []

        async with UnitOfWork(self._sessionmaker) as uow:
            stmt = (
                select(SlotRow)
                .where(
                    SlotRow.hold_state == SlotHoldState.OPEN.value,
                    SlotRow.scheduled_for <= cutoff,
                )
                .order_by(SlotRow.scheduled_for.asc())
                .with_for_update()
            )
            candidates = list((await uow.session.execute(stmt)).scalars().all())
            for slot in candidates:
                state = SlotHoldState(slot.hold_state)
                if state in HOLD_STATES_SHIELDED_FROM_T6H:
                    continue
                if not can_auto_release_slot(state, slot.scheduled_for, now=current_time):
                    continue
                assert_slot_can_auto_release(state, slot.scheduled_for, now=current_time)
                next_state = assert_slot_transition(state, SlotHoldState.RELEASED)
                slot.hold_state = next_state.value
                slot.updated_at = current_time
                await uow.session.flush()
                await self._record_event(
                    uow,
                    correlation_id=corr,
                    actor=actor,
                    event_type="slot.auto_released_t6h",
                    entity_type="slot",
                    entity_id=slot.id,
                    payload={
                        "channel_id": str(slot.channel_id),
                        "slot_key": slot.slot_key,
                        "scheduled_for": slot.scheduled_for.isoformat(),
                    },
                )
                released.append(slot)
            await uow.commit()
        return released

    # ------------------------------------------------------------------
    # Social Account Linking (Encrypted BYTEA + Personal YT Hard-Block)
    # ------------------------------------------------------------------

    async def link_social_account(
        self,
        actor: VerifiedActor,
        *,
        channel_id: UUID,
        platform: Platform,
        provider: Provider,
        external_account_id: str,
        display_name: str,
        credentials: Mapping[str, Any] | str,
        handle: str = "",
        oauth_app_key: str = "",
        ai_disclosure_default: bool = False,
        expected_youtube_channel_id: str | None = None,
        blocked_youtube_channel_ids: Iterable[str] = (),
        token_expires_at: datetime | None = None,
        metadata_json: dict[str, Any] | None = None,
        correlation_id: str | None = None,
    ) -> SocialAccountRow:
        ai_disc = require_strict_bool(ai_disclosure_default, field="ai_disclosure_default")
        if self._cipher is None:
            raise RuntimeError("TokenCipher is required to encrypt social account credentials")

        if platform == Platform.YOUTUBE:
            assert_safe_youtube_target(
                display_name,
                external_account_id,
                handle=handle,
                expected_channel_id=expected_youtube_channel_id,
                extra_blocked_titles=self._extra_blocked_yt_titles,
                blocked_channel_ids=(*self._blocked_yt_ids, *blocked_youtube_channel_ids),
            )

        if isinstance(credentials, str):
            plaintext = credentials
        else:
            plaintext = json.dumps(dict(credentials), sort_keys=True, separators=(",", ":"))
        if not plaintext.strip():
            raise ValueError("credentials must not be empty")
        encrypted_blob = self._cipher.encrypt(plaintext)

        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            channel = await uow.channels.get(channel_id)
            if channel is None:
                raise LookupError(f"Unknown channel {channel_id}")
            account = await uow.accounts.create(
                channel_id=channel.id,
                platform=platform,
                provider=provider,
                external_account_id=external_account_id.strip(),
                display_name=display_name.strip(),
                encrypted_credentials=encrypted_blob,
                handle=handle.strip(),
                oauth_app_key=oauth_app_key.strip(),
                ai_disclosure_default=ai_disc,
                token_expires_at=token_expires_at,
                metadata_json=metadata_json,
            )
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type="social_account.linked",
                entity_type="social_account",
                entity_id=account.id,
                payload={
                    "channel_id": str(channel.id),
                    "platform": account.platform,
                    "provider": account.provider,
                    "external_account_id": account.external_account_id,
                    "ai_disclosure_default": account.ai_disclosure_default,
                },
            )
            await uow.commit()
            return account

    # ------------------------------------------------------------------
    # The 4 Human-Only Gates
    # ------------------------------------------------------------------

    async def approve_launch(
        self,
        actor: VerifiedActor,
        cmd: ApproveChannelLaunchCmd,
        *,
        correlation_id: str | None = None,
    ) -> ChannelRow:
        approved = require_strict_bool(cmd.approved, field="approved")
        assert_human_gate(actor, HumanGateScope.APPROVE_LAUNCH)

        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            channel = await uow.session.get(ChannelRow, cmd.channel_id, with_for_update=True)
            if channel is None:
                raise LookupError(f"Unknown channel {cmd.channel_id}")
            current = ChannelLifecycleState(channel.lifecycle_state)
            if current not in (
                ChannelLifecycleState.INCUBATING,
                ChannelLifecycleState.LAUNCH_PENDING_APPROVAL,
            ):
                raise ChannelLifecycleError(
                    f"Channel {channel.slug!r} in state {current.value!r} is not awaiting launch"
                )

            now = utcnow()
            if approved:
                if current == ChannelLifecycleState.INCUBATING:
                    current = assert_channel_transition(
                        current, ChannelLifecycleState.LAUNCH_PENDING_APPROVAL
                    )
                target = assert_channel_transition(current, ChannelLifecycleState.FIRST_FIVE_GATED)
                channel.lifecycle_state = target.value
                channel.launch_approved_by = actor.actor_id
                channel.launch_approved_at = now
                event_type = "channel.launch_approved"
            else:
                if current == ChannelLifecycleState.LAUNCH_PENDING_APPROVAL:
                    target = assert_channel_transition(current, ChannelLifecycleState.INCUBATING)
                    channel.lifecycle_state = target.value
                event_type = "channel.launch_rejected"

            channel.updated_at = now
            await uow.session.flush()
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type=event_type,
                entity_type="channel",
                entity_id=channel.id,
                payload={
                    "approved": approved,
                    "lifecycle_state": channel.lifecycle_state,
                    "note": cmd.note,
                },
            )
            await uow.commit()
            return channel

    async def approve_first_five(
        self,
        actor: VerifiedActor,
        *,
        channel_id: UUID,
        dailies_review_id: UUID,
        approved: bool,
        note: str = "",
        correlation_id: str | None = None,
    ) -> tuple[ChannelRow, DailiesReviewRow]:
        is_approved = require_strict_bool(approved, field="approved")
        assert_human_gate(actor, HumanGateScope.APPROVE_FIRST_FIVE)

        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            channel = await uow.session.get(ChannelRow, channel_id, with_for_update=True)
            if channel is None:
                raise LookupError(f"Unknown channel {channel_id}")
            review = await uow.session.get(
                DailiesReviewRow, dailies_review_id, with_for_update=True
            )
            if review is None:
                raise LookupError(f"Unknown dailies review {dailies_review_id}")
            slot = await uow.session.get(SlotRow, review.slot_id)
            if slot is None or slot.channel_id != channel.id:
                raise GateRejectedError(
                    f"Dailies review {dailies_review_id} does not belong to channel {channel_id}"
                )

            current_state = ChannelLifecycleState(channel.lifecycle_state)
            if current_state in (
                ChannelLifecycleState.INCUBATING,
                ChannelLifecycleState.LAUNCH_PENDING_APPROVAL,
                ChannelLifecycleState.PAUSED,
                ChannelLifecycleState.ARCHIVED,
            ):
                raise GateRejectedError(
                    f"Channel {channel.slug!r} in state {current_state.value!r} cannot clear "
                    "first-five publish gate"
                )
            if (
                current_state == ChannelLifecycleState.FIRST_FIVE_GATED
                and channel.published_count >= FIRST_FIVE_PUBLISH_THRESHOLD
            ):
                raise GateRejectedError(
                    f"Channel {channel.slug!r} already reached {FIRST_FIVE_PUBLISH_THRESHOLD} "
                    "first-five gated publishes; graduate lifecycle before further publishes"
                )

            now = utcnow()
            if is_approved:
                if not review.first_five_approved:
                    review.first_five_approved = True
                    review.reviewer_actor_id = actor.actor_id
                    if note:
                        review.reviewer_note = note
                    review.decided_at = now
                    channel.published_count += 1
                    graduated = next_lifecycle_after_publish(current_state, channel.published_count)
                    channel.lifecycle_state = graduated.value
                    channel.updated_at = now
                event_type = "channel.first_five_approved"
            else:
                review.first_five_approved = False
                review.reviewer_actor_id = actor.actor_id
                if note:
                    review.reviewer_note = note
                review.decided_at = now
                event_type = "channel.first_five_rejected"

            await uow.session.flush()
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type=event_type,
                entity_type="channel",
                entity_id=channel.id,
                payload={
                    "dailies_review_id": str(review.id),
                    "approved": is_approved,
                    "published_count": channel.published_count,
                    "lifecycle_state": channel.lifecycle_state,
                    "note": note,
                },
            )
            await uow.commit()
            return channel, review

    async def approve_dailies(
        self,
        actor: VerifiedActor,
        cmd: SubmitDailiesDecisionCmd,
        *,
        correlation_id: str | None = None,
    ) -> DailiesReviewRow:
        approve_ff = require_strict_bool(cmd.approve_first_five, field="approve_first_five")
        assert_human_gate(actor, HumanGateScope.APPROVE_DAILIES)
        if approve_ff:
            assert_human_gate(actor, HumanGateScope.APPROVE_FIRST_FIVE)

        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            review = await uow.session.get(
                DailiesReviewRow, cmd.dailies_review_id, with_for_update=True
            )
            if review is None:
                raise LookupError(f"Unknown dailies review {cmd.dailies_review_id}")
            slot = await uow.session.get(SlotRow, review.slot_id, with_for_update=True)
            if slot is None:
                raise LookupError(f"Unknown slot {review.slot_id}")
            channel = await uow.session.get(ChannelRow, slot.channel_id, with_for_update=True)
            if channel is None:
                raise LookupError(f"Unknown channel {slot.channel_id}")

            current_decision = DailiesDecision(review.decision)
            target_decision = assert_dailies_decision_transition(current_decision, cmd.decision)

            if target_decision == DailiesDecision.APPROVED and review.card_payload_json:
                card = DailiesCard.model_validate(review.card_payload_json)
                validate_dailies_card(card)

            now = utcnow()
            was_first_five_approved = review.first_five_approved
            review.decision = target_decision.value
            review.reviewer_actor_id = actor.actor_id
            review.reviewer_note = cmd.note
            review.decided_at = now
            if approve_ff and target_decision == DailiesDecision.APPROVED:
                review.first_five_approved = True

            current_slot_state = SlotHoldState(slot.hold_state)
            if target_decision == DailiesDecision.APPROVED:
                if current_slot_state in (SlotHoldState.COMMISSIONED, SlotHoldState.REWORKING):
                    slot.hold_state = assert_slot_transition(
                        current_slot_state, SlotHoldState.LOCKED
                    ).value
                if approve_ff and not was_first_five_approved:
                    ch_state = ChannelLifecycleState(channel.lifecycle_state)
                    if (
                        ch_state == ChannelLifecycleState.FIRST_FIVE_GATED
                        and channel.published_count >= FIRST_FIVE_PUBLISH_THRESHOLD
                    ):
                        raise GateRejectedError(
                            f"Channel {channel.slug!r} exceeded first-five gated cap"
                        )
                    channel.published_count += 1
                    channel.lifecycle_state = next_lifecycle_after_publish(
                        ch_state, channel.published_count
                    ).value
                    channel.updated_at = now
                event_type = "dailies.approved"
            elif target_decision == DailiesDecision.CHANGES_REQUESTED:
                if current_slot_state != SlotHoldState.REWORKING:
                    slot.hold_state = assert_slot_transition(
                        current_slot_state, SlotHoldState.REWORKING
                    ).value
                event_type = "dailies.changes_requested"
            else:
                if current_slot_state != SlotHoldState.REWORKING:
                    slot.hold_state = assert_slot_transition(
                        current_slot_state, SlotHoldState.REWORKING
                    ).value
                event_type = "dailies.recalled"

            slot.updated_at = now
            await uow.session.flush()
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type=event_type,
                entity_type="dailies_review",
                entity_id=review.id,
                payload={
                    "slot_id": str(slot.id),
                    "decision": review.decision,
                    "first_five_approved": review.first_five_approved,
                    "hold_state": slot.hold_state,
                    "note": cmd.note,
                },
            )
            await uow.commit()
            return review

    async def approve_comment_reply(
        self,
        actor: VerifiedActor,
        cmd: ApprovePublicReplyCmd,
        *,
        correlation_id: str | None = None,
    ) -> CommentThreadRow:
        approved = require_strict_bool(cmd.approved, field="approved")
        assert_human_gate(actor, HumanGateScope.PUBLIC_REPLY)
        assert_clean_public_text(cmd.reply_text, field="reply_text")

        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            thread = await uow.session.get(
                CommentThreadRow, cmd.comment_thread_id, with_for_update=True
            )
            if thread is None:
                raise LookupError(f"Unknown comment thread {cmd.comment_thread_id}")

            now = utcnow()
            thread.reply_draft_text = cmd.reply_text
            thread.approved_by_actor = actor.actor_id
            thread.approved_at = now
            if approved:
                thread.reply_status = CommentReplyStatus.REPLIED.value
                event_type = "comment.reply_approved"
            else:
                thread.reply_status = CommentReplyStatus.IGNORED.value
                event_type = "comment.reply_rejected"
            thread.updated_at = now
            await uow.session.flush()
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type=event_type,
                entity_type="comment_thread",
                entity_id=thread.id,
                payload={
                    "channel_id": str(thread.channel_id),
                    "approved": approved,
                    "reply_status": thread.reply_status,
                },
            )
            await uow.commit()
            return thread

    # ------------------------------------------------------------------
    # Commissioning, Dailies Delivery, Rework, Scheduling & Atomic Recall
    # ------------------------------------------------------------------

    async def commission_slot(
        self,
        actor: VerifiedActor,
        cmd: CommissionSlotCmd,
        *,
        correlation_id: str | None = None,
    ) -> CommissionOrderRow:
        requires_paid = require_strict_bool(cmd.requires_paid_spend, field="requires_paid_spend")
        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            existing = await uow.commissions.get_by_idempotency_key(cmd.idempotency_key)
            if existing is not None:
                return existing

            slot = await uow.session.get(SlotRow, cmd.slot_id, with_for_update=True)
            if slot is None:
                raise LookupError(f"Unknown slot {cmd.slot_id}")

            current = SlotHoldState(slot.hold_state)
            target = assert_slot_transition(current, SlotHoldState.COMMISSIONED)

            brief = dict(cmd.brief)
            brief["requires_paid_spend"] = requires_paid
            if cmd.recipe_id is not None:
                brief["recipe_id"] = str(cmd.recipe_id)

            order = await uow.commissions.create(
                slot_id=slot.id,
                channel_id=slot.channel_id,
                idempotency_key=cmd.idempotency_key,
                brief_json=brief,
                status=CommissionOrderStatus.SUBMITTED,
            )
            slot.hold_state = target.value
            slot.active_commission_id = order.id
            slot.updated_at = utcnow()
            await uow.session.flush()
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type="slot.commissioned",
                entity_type="commission_order",
                entity_id=order.id,
                payload={
                    "slot_id": str(slot.id),
                    "channel_id": str(slot.channel_id),
                    "hold_state": slot.hold_state,
                    "idempotency_key": order.idempotency_key,
                },
            )
            await uow.commit()
            return order

    async def receive_commission_delivery(
        self,
        actor: VerifiedActor,
        *,
        commission_order_id: UUID,
        card: DailiesCard,
        cost_usd: Decimal = Decimal("0"),
        correlation_id: str | None = None,
    ) -> DailiesReviewRow:
        validated = validate_dailies_card(card)
        if validated.commission_order_id != commission_order_id:
            raise ValueError("DailiesCard.commission_order_id does not match commission_order_id")

        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            order = await uow.session.get(
                CommissionOrderRow, commission_order_id, with_for_update=True
            )
            if order is None:
                raise LookupError(f"Unknown commission order {commission_order_id}")
            slot = await uow.session.get(SlotRow, order.slot_id, with_for_update=True)
            if slot is None:
                raise LookupError(f"Unknown slot {order.slot_id}")
            if validated.slot_id != slot.id:
                raise ValueError("DailiesCard.slot_id does not match commission order slot_id")

            card_payload = validated.model_dump(mode="json")
            await uow.commissions.record_deliverable(
                order.id,
                deliverable_version=validated.deliverable_version,
                deliverable_digest_sha256=validated.deliverable_digest_sha256,
                deliverable_json=card_payload,
                cost_usd=cost_usd,
            )

            existing_stmt = (
                select(DailiesReviewRow)
                .where(
                    DailiesReviewRow.commission_order_id == order.id,
                    DailiesReviewRow.deliverable_version == validated.deliverable_version,
                )
                .with_for_update()
            )
            review = (await uow.session.execute(existing_stmt)).scalar_one_or_none()
            if review is None:
                review = await uow.dailies.create_review(
                    slot_id=slot.id,
                    commission_order_id=order.id,
                    deliverable_version=validated.deliverable_version,
                    deliverable_digest_sha256=validated.deliverable_digest_sha256,
                    card_payload_json=card_payload,
                )
            else:
                review.deliverable_digest_sha256 = validated.deliverable_digest_sha256
                review.card_payload_json = card_payload
                review.decision = DailiesDecision.PENDING.value
                await uow.session.flush()

            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type="commission.delivered",
                entity_type="dailies_review",
                entity_id=review.id,
                payload={
                    "slot_id": str(slot.id),
                    "commission_order_id": str(order.id),
                    "deliverable_version": review.deliverable_version,
                    "deliverable_digest_sha256": review.deliverable_digest_sha256,
                },
            )
            await uow.commit()
            return review

    async def request_dailies_changes(
        self,
        actor: VerifiedActor,
        *,
        dailies_review_id: UUID,
        note: str,
        correlation_id: str | None = None,
    ) -> tuple[DailiesReviewRow, SlotRow]:
        assert_human_gate(actor, HumanGateScope.APPROVE_DAILIES)
        cleaned_note = note.strip()
        if not cleaned_note:
            raise ValueError("Change request note must not be empty")

        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            review = await uow.session.get(
                DailiesReviewRow, dailies_review_id, with_for_update=True
            )
            if review is None:
                raise LookupError(f"Unknown dailies review {dailies_review_id}")
            slot = await uow.session.get(SlotRow, review.slot_id, with_for_update=True)
            if slot is None:
                raise LookupError(f"Unknown slot {review.slot_id}")
            order = await uow.session.get(
                CommissionOrderRow, review.commission_order_id, with_for_update=True
            )

            target_decision = assert_dailies_decision_transition(
                DailiesDecision(review.decision), DailiesDecision.CHANGES_REQUESTED
            )
            now = utcnow()
            review.decision = target_decision.value
            review.reviewer_actor_id = actor.actor_id
            review.reviewer_note = cleaned_note
            review.decided_at = now

            current_hold = SlotHoldState(slot.hold_state)
            if current_hold != SlotHoldState.REWORKING:
                slot.hold_state = assert_slot_transition(
                    current_hold, SlotHoldState.REWORKING
                ).value
            slot.updated_at = now

            if order is not None:
                order.status = CommissionOrderStatus.REWORK_REQUESTED.value
                order.updated_at = now

            await uow.session.flush()
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type="dailies.changes_requested",
                entity_type="dailies_review",
                entity_id=review.id,
                payload={
                    "slot_id": str(slot.id),
                    "hold_state": slot.hold_state,
                    "scheduled_for": slot.scheduled_for.isoformat(),
                    "note": cleaned_note,
                },
            )
            await uow.commit()
            return review, slot

    async def schedule_delivery(
        self,
        actor: VerifiedActor,
        cmd: ScheduleDeliveryCmd,
        *,
        dailies_review_id: UUID,
        publisher_backend: PublisherBackend | None = None,
        correlation_id: str | None = None,
    ) -> DeliveryRow:
        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            existing = await uow.deliveries.get_by_idempotency_key(cmd.idempotency_key)
            if existing is not None:
                return existing

            slot = await uow.session.get(SlotRow, cmd.slot_id, with_for_update=True)
            if slot is None:
                raise LookupError(f"Unknown slot {cmd.slot_id}")
            channel = await uow.session.get(ChannelRow, slot.channel_id, with_for_update=True)
            if channel is None:
                raise LookupError(f"Unknown channel {slot.channel_id}")
            review = await uow.session.get(
                DailiesReviewRow, dailies_review_id, with_for_update=True
            )
            if review is None or review.slot_id != slot.id:
                raise GateRejectedError(
                    f"Dailies review {dailies_review_id} missing or belongs to another slot"
                )
            if review.decision != DailiesDecision.APPROVED.value:
                raise GateRejectedError(
                    f"Dailies review {review.id} is {review.decision!r}, not approved"
                )

            assert_channel_can_publish(
                ChannelLifecycleState(channel.lifecycle_state),
                published_count=channel.published_count,
                has_first_five_approval=review.first_five_approved,
            )

            account = await uow.accounts.get(cmd.social_account_id)
            if account is None or account.channel_id != channel.id:
                raise LookupError(
                    f"Unknown social account {cmd.social_account_id} for channel {channel.id}"
                )
            if account.platform != cmd.platform.value:
                raise ValueError(
                    f"Account platform {account.platform!r} does not match {cmd.platform.value!r}"
                )
            if cmd.platform == Platform.YOUTUBE:
                assert_safe_youtube_target(
                    account.display_name,
                    account.external_account_id,
                    handle=account.handle,
                    extra_blocked_titles=self._extra_blocked_yt_titles,
                    blocked_channel_ids=self._blocked_yt_ids,
                )

            backend = publisher_backend or PublisherBackend(channel.publisher_backend)
            scheduled_for = cmd.scheduled_for or slot.scheduled_for
            initial_state = DeliveryState.SCHEDULED if scheduled_for else DeliveryState.QUEUED
            delivery = await uow.deliveries.create(
                slot_id=slot.id,
                channel_id=channel.id,
                social_account_id=account.id,
                dailies_review_id=review.id,
                publisher_backend=backend,
                platform=cmd.platform,
                post_type=cmd.post_type,
                idempotency_key=cmd.idempotency_key,
                state=initial_state,
                scheduled_for=scheduled_for,
                title=cmd.title,
                text_body=cmd.text,
                ai_disclosure_sent=cmd.ai_disclosure,
                payload_json={
                    "tags": list(cmd.tags),
                    "media_uris": list(cmd.media_uris),
                    "made_for_kids": cmd.made_for_kids,
                },
            )
            current_hold = SlotHoldState(slot.hold_state)
            if current_hold == SlotHoldState.LOCKED:
                slot.hold_state = assert_slot_transition(current_hold, SlotHoldState.BOOKED).value
                slot.updated_at = utcnow()
                await uow.session.flush()

            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type="delivery.scheduled",
                entity_type="delivery",
                entity_id=delivery.id,
                payload={
                    "slot_id": str(slot.id),
                    "platform": delivery.platform,
                    "state": delivery.state,
                    "publisher_backend": delivery.publisher_backend,
                },
            )
            await uow.commit()
            return delivery

    async def atomic_recall(
        self,
        actor: VerifiedActor,
        cmd: RecallDeliveryCmd,
        *,
        remote_delete_fn: Callable[[DeliveryRow], Awaitable[bool]] | None = None,
        correlation_id: str | None = None,
    ) -> tuple[DeliveryRow, SlotRow]:
        delete_remote = require_strict_bool(cmd.delete_remote, field="delete_remote")
        corr = correlation_id or str(uuid4())

        async with UnitOfWork(self._sessionmaker) as uow:
            delivery = await uow.session.get(DeliveryRow, cmd.delivery_id, with_for_update=True)
            if delivery is None:
                raise LookupError(f"Unknown delivery {cmd.delivery_id}")
            slot = await uow.session.get(SlotRow, delivery.slot_id, with_for_update=True)
            if slot is None:
                raise LookupError(f"Unknown slot {delivery.slot_id}")

            if delivery.state in (DeliveryState.RECALLED.value, DeliveryState.CANCELLED.value):
                raise ValueError(f"Delivery {delivery.id} is already {delivery.state!r}")

            needs_remote = delete_remote and (
                delivery.remote_post_id is not None or remote_delete_fn is not None
            )
            if needs_remote:
                remote_id = delivery.remote_post_id or str(delivery.id)
                delivery.state = DeliveryState.DELETING.value
                delivery.updated_at = utcnow()
                await uow.session.flush()

                delete_error_detail: str | None = None
                delete_cause: Exception | None = None
                if remote_delete_fn is None:
                    delete_error_detail = (
                        "Remote delete callback is required for a published/remote delivery"
                    )
                else:
                    try:
                        ok = await remote_delete_fn(delivery)
                        assert_remote_delete_succeeded(
                            ok,
                            platform=Platform(delivery.platform),
                            remote_post_id=remote_id,
                            detail="remote delete returned False",
                        )
                    except DeleteFailedError as exc:
                        delete_error_detail = str(exc)
                        delete_cause = exc
                    except Exception as exc:
                        delete_error_detail = f"{exc.__class__.__name__}: {exc}"
                        delete_cause = exc

                if delete_error_detail is not None:
                    delivery.state = DeliveryState.DELETE_FAILED.value
                    delivery.last_error = delete_error_detail
                    delivery.updated_at = utcnow()
                    await uow.session.flush()
                    await self._record_event(
                        uow,
                        correlation_id=corr,
                        actor=actor,
                        event_type="delivery.delete_failed",
                        entity_type="delivery",
                        entity_id=delivery.id,
                        payload={
                            "slot_id": str(slot.id),
                            "platform": delivery.platform,
                            "detail": delete_error_detail,
                        },
                    )
                    await uow.commit()
                    if delete_cause is not None:
                        raise DeleteFailedError(delete_error_detail) from delete_cause
                    raise DeleteFailedError(delete_error_detail)

            now = utcnow()
            delivery.state = DeliveryState.RECALLED.value
            delivery.last_error = cmd.reason
            delivery.updated_at = now
            await uow.session.flush()

            # Confirm 0 active duplicates remain for (slot_id, platform) before holding reworking.
            active_remaining = await uow.deliveries.get_active_for_slot_platform(
                slot.id, Platform(delivery.platform)
            )
            if active_remaining is not None:
                raise DeleteFailedError(
                    f"Active duplicate delivery {active_remaining.id} still exists for "
                    f"slot {slot.id} on {delivery.platform!r}"
                )

            current_hold = SlotHoldState(slot.hold_state)
            if current_hold != SlotHoldState.REWORKING:
                slot.hold_state = assert_slot_transition(
                    current_hold, SlotHoldState.REWORKING
                ).value
            slot.updated_at = now
            await uow.session.flush()

            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type="delivery.recalled",
                entity_type="delivery",
                entity_id=delivery.id,
                payload={
                    "slot_id": str(slot.id),
                    "platform": delivery.platform,
                    "hold_state": slot.hold_state,
                    "scheduled_for": slot.scheduled_for.isoformat(),
                    "reason": cmd.reason,
                },
            )
            await uow.commit()
            return delivery, slot

    # ------------------------------------------------------------------
    # Pacific Time Quotas, Analytics, Sunset & Comment Queueing
    # ------------------------------------------------------------------

    async def check_or_debit_pt_quota(
        self,
        actor: VerifiedActor,
        *,
        oauth_app_key: str,
        bucket_name: str,
        cost: int,
        debit: bool = True,
        now: datetime | None = None,
        limit_override: int | None = None,
        correlation_id: str | None = None,
    ) -> QuotaCheckResult:
        should_debit = require_strict_bool(debit, field="debit")
        current_time = now or utcnow()
        pt_date = current_pt_date(current_time)
        corr = correlation_id or str(uuid4())

        async with UnitOfWork(self._sessionmaker) as uow:
            stmt = (
                select(QuotaBucketRow)
                .where(
                    QuotaBucketRow.oauth_app_key == oauth_app_key,
                    QuotaBucketRow.bucket_date_pt == pt_date,
                    QuotaBucketRow.bucket_name == bucket_name,
                )
                .with_for_update()
            )
            existing = (await uow.session.execute(stmt)).scalar_one_or_none()
            used = existing.used_count if existing is not None else 0

            check = assert_pacific_quota(
                bucket_name=bucket_name,
                used=used,
                cost=cost,
                now=current_time,
                limit_override=limit_override,
            )
            if not should_debit or cost == 0:
                return check

            updated = await uow.quotas.increment_bucket(
                oauth_app_key=oauth_app_key,
                bucket_date_pt=pt_date,
                bucket_name=bucket_name,
                delta=cost,
                limit_count=check.limit,
            )
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type="quota.debited",
                entity_type="quota_bucket",
                entity_id=updated.id,
                payload={
                    "oauth_app_key": oauth_app_key,
                    "bucket_date_pt": check.bucket_date_pt,
                    "bucket_name": bucket_name,
                    "cost": cost,
                    "used": updated.used_count,
                    "limit": updated.limit_count,
                },
            )
            await uow.commit()
            return QuotaCheckResult(
                bucket_name=bucket_name,
                bucket_date_pt=check.bucket_date_pt,
                used=updated.used_count,
                requested=cost,
                limit=updated.limit_count,
                remaining=max(0, updated.limit_count - updated.used_count),
                allowed=True,
            )

    async def record_analytics_snapshot(
        self,
        actor: VerifiedActor,
        *,
        channel_id: UUID,
        snapshot: AnalyticsSnapshotSpec,
        delivery_id: UUID | None = None,
        extra_json: dict[str, Any] | None = None,
        correlation_id: str | None = None,
    ) -> AnalyticsSnapshotRow:
        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            channel = await uow.channels.get(channel_id)
            if channel is None:
                raise LookupError(f"Unknown channel {channel_id}")
            row = await uow.analytics.record_snapshot(
                channel_id=channel.id,
                delivery_id=delivery_id,
                platform=snapshot.platform,
                remote_post_id=snapshot.remote_post_id,
                captured_at=snapshot.captured_at,
                views=snapshot.views,
                likes=snapshot.likes,
                comments=snapshot.comments,
                shares=snapshot.shares,
                watch_time_sec=snapshot.watch_time_sec,
                estimated_revenue_usd=snapshot.estimated_revenue_usd,
                extra_json=extra_json,
            )
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type="analytics.snapshot_recorded",
                entity_type="analytics_snapshot",
                entity_id=row.id,
                payload={
                    "channel_id": str(channel.id),
                    "platform": row.platform,
                    "remote_post_id": row.remote_post_id,
                    "views": row.views,
                },
            )
            await uow.commit()
            return row

    async def evaluate_sunset_candidates(
        self,
        actor: VerifiedActor,
        *,
        now: datetime | None = None,
        monthly_pnl_by_channel: Mapping[UUID, Sequence[MonthlyPnL]] | None = None,
        monetization_trending_by_channel: Mapping[UUID, bool] | None = None,
        correlation_id: str | None = None,
    ) -> dict[UUID, SunsetEvaluation]:
        current_time = now or utcnow()
        if current_time.tzinfo is None or current_time.utcoffset() is None:
            raise ValueError("now must be timezone-aware")

        corr = correlation_id or str(uuid4())
        evaluations: dict[UUID, SunsetEvaluation] = {}

        async with UnitOfWork(self._sessionmaker) as uow:
            stmt = (
                select(ChannelRow)
                .where(ChannelRow.lifecycle_state.in_(_SUNSET_ELIGIBLE_STATES))
                .order_by(ChannelRow.created_at.asc())
                .with_for_update()
            )
            channels = list((await uow.session.execute(stmt)).scalars().all())
            for channel in channels:
                anchor = channel.launch_approved_at or channel.created_at
                days_live = max(0, (current_time - anchor).days)

                if (
                    monetization_trending_by_channel is not None
                    and channel.id in monetization_trending_by_channel
                ):
                    trending = require_strict_bool(
                        monetization_trending_by_channel[channel.id],
                        field="trending_toward_monetization",
                    )
                else:
                    raw_trending = channel.metadata_json.get("trending_toward_monetization", False)
                    trending = require_strict_bool(
                        raw_trending, field="trending_toward_monetization"
                    )

                if monthly_pnl_by_channel is not None and channel.id in monthly_pnl_by_channel:
                    pnl_rows = list(monthly_pnl_by_channel[channel.id])
                else:
                    pnl_rows = await self._load_channel_monthly_pnl(uow.session, channel.id)

                evaluation = evaluate_channel_sunset(
                    days_live=days_live,
                    trending_toward_monetization=trending,
                    monthly_pnl=pnl_rows,
                )
                evaluations[channel.id] = evaluation

                if (
                    evaluation.recommend_sunset
                    and channel.lifecycle_state != ChannelLifecycleState.SUNSET_RECOMMENDED.value
                ):
                    current_state = ChannelLifecycleState(channel.lifecycle_state)
                    target = assert_channel_transition(
                        current_state, ChannelLifecycleState.SUNSET_RECOMMENDED
                    )
                    channel.lifecycle_state = target.value
                    channel.updated_at = current_time
                    await uow.session.flush()
                    await self._record_event(
                        uow,
                        correlation_id=corr,
                        actor=actor,
                        event_type="channel.sunset_recommended",
                        entity_type="channel",
                        entity_id=channel.id,
                        payload={
                            "slug": channel.slug,
                            "reason": evaluation.reason.value,
                            "days_live": evaluation.days_live,
                            "consecutive_loss_months": evaluation.consecutive_loss_months,
                        },
                    )

            await uow.commit()
        return evaluations

    async def ingest_comment_thread(
        self,
        actor: VerifiedActor,
        *,
        channel_id: UUID,
        social_account_id: UUID,
        platform: Platform,
        remote_thread_id: str,
        remote_post_id: str,
        comment_text: str,
        author_name: str = "",
        delivery_id: UUID | None = None,
        correlation_id: str | None = None,
    ) -> CommentThreadRow:
        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            thread = await uow.comments.create_thread(
                channel_id=channel_id,
                social_account_id=social_account_id,
                platform=platform,
                remote_thread_id=remote_thread_id,
                remote_post_id=remote_post_id,
                comment_text=comment_text,
                author_name=author_name,
                delivery_id=delivery_id,
            )
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type="comment.thread_ingested",
                entity_type="comment_thread",
                entity_id=thread.id,
                payload={"channel_id": str(channel_id), "platform": platform.value},
            )
            await uow.commit()
            return thread

    async def queue_comment_reply(
        self,
        actor: VerifiedActor,
        *,
        comment_thread_id: UUID,
        draft_text: str,
        correlation_id: str | None = None,
    ) -> CommentThreadRow:
        cleaned = draft_text.strip()
        if not cleaned:
            raise ValueError("draft_text must not be empty")
        assert_clean_public_text(cleaned, field="draft_text")

        corr = correlation_id or str(uuid4())
        async with UnitOfWork(self._sessionmaker) as uow:
            thread = await uow.session.get(
                CommentThreadRow, comment_thread_id, with_for_update=True
            )
            if thread is None:
                raise LookupError(f"Unknown comment thread {comment_thread_id}")
            thread.reply_draft_text = cleaned
            thread.reply_status = CommentReplyStatus.PENDING_HUMAN_APPROVAL.value
            thread.updated_at = utcnow()
            await uow.session.flush()
            await self._record_event(
                uow,
                correlation_id=corr,
                actor=actor,
                event_type="comment.reply_queued",
                entity_type="comment_thread",
                entity_id=thread.id,
                payload={
                    "channel_id": str(thread.channel_id),
                    "reply_status": thread.reply_status,
                },
            )
            await uow.commit()
            return thread

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    async def _load_channel_monthly_pnl(
        self, session: AsyncSession, channel_id: UUID
    ) -> list[MonthlyPnL]:
        snaps = list(
            (
                await session.execute(
                    select(AnalyticsSnapshotRow).where(
                        AnalyticsSnapshotRow.channel_id == channel_id
                    )
                )
            )
            .scalars()
            .all()
        )
        orders = list(
            (
                await session.execute(
                    select(CommissionOrderRow).where(CommissionOrderRow.channel_id == channel_id)
                )
            )
            .scalars()
            .all()
        )

        revenue_by_month: dict[str, Decimal] = {}
        for snap in snaps:
            ym = snap.captured_at.strftime("%Y-%m")
            revenue_by_month[ym] = (
                revenue_by_month.get(ym, Decimal("0")) + snap.estimated_revenue_usd
            )

        spend_by_month: dict[str, Decimal] = {}
        for order in orders:
            ym = order.created_at.strftime("%Y-%m")
            spend_by_month[ym] = spend_by_month.get(ym, Decimal("0")) + order.cost_usd

        months = sorted(revenue_by_month.keys() | spend_by_month.keys())
        return [
            MonthlyPnL(
                year_month=ym,
                revenue_usd=revenue_by_month.get(ym, Decimal("0")),
                spend_usd=spend_by_month.get(ym, Decimal("0")),
            )
            for ym in months
        ]

    async def _record_event(
        self,
        uow: UnitOfWork,
        *,
        correlation_id: str,
        actor: VerifiedActor,
        event_type: str,
        entity_type: str,
        entity_id: UUID,
        payload: dict[str, Any],
    ) -> EventRow:
        event = await uow.events.append(
            correlation_id=correlation_id,
            actor_kind=actor.actor_kind,
            actor_id=actor.actor_id,
            event_type=event_type,
            entity_type=entity_type,
            entity_id=entity_id,
            payload_json=payload,
        )
        await self._notify_outbox(
            uow.session,
            seq=event.seq,
            correlation_id=correlation_id,
            event_type=event_type,
            entity_type=entity_type,
            entity_id=entity_id,
        )
        return event

    async def _notify_outbox(
        self,
        session: AsyncSession,
        *,
        seq: int,
        correlation_id: str,
        event_type: str,
        entity_type: str,
        entity_id: UUID,
    ) -> None:
        payload = json.dumps(
            {
                "seq": seq,
                "correlation_id": correlation_id,
                "event_type": event_type,
                "entity_type": entity_type,
                "entity_id": str(entity_id),
            },
            separators=(",", ":"),
        )
        await session.execute(
            text("SELECT pg_notify('lumen_social_events', :payload)"),
            {"payload": payload},
        )
