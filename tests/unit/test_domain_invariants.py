from __future__ import annotations

import ast
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

import pytest
from pydantic import ValidationError

from lumen_social.domain.analytics import (
    MonthlyPnL,
    SunsetReason,
    evaluate_channel_sunset,
)
from lumen_social.domain.channels import (
    BibleVersionSpec,
    ChannelLifecycleError,
    ChannelRecipeStepSpec,
    ChannelSpec,
    assert_channel_can_publish,
    assert_channel_transition,
    next_lifecycle_after_publish,
    requires_first_five_human_gate,
    validate_format_recipe_steps,
)
from lumen_social.domain.commands import (
    ApproveChannelLaunchCmd,
    ApprovePublicReplyCmd,
    CommissionSlotCmd,
    RecallDeliveryCmd,
    ScheduleDeliveryCmd,
    SubmitDailiesDecisionCmd,
    VerifiedActor,
    assert_human_gate,
)
from lumen_social.domain.dailies import (
    DailiesCard,
    DailiesMediaAsset,
    PlatformPostPreview,
    assert_dailies_decision_transition,
    validate_dailies_card,
)
from lumen_social.domain.publishing import (
    BLOCKED_YT_TITLES,
    PACIFIC_DAILY_QUOTA_CAPS,
    assert_pacific_quota,
    assert_remote_delete_succeeded,
    assert_safe_youtube_target,
    check_pacific_quota,
    current_pt_date_str,
    validate_text_limits,
)
from lumen_social.domain.slots import (
    HOLD_STATES_SHIELDED_FROM_T6H,
    assert_slot_can_auto_release,
    assert_slot_transition,
    can_auto_release_slot,
)
from lumen_social.domain.types import (
    ActorKind,
    ChannelLifecycleState,
    DailiesDecision,
    DeleteFailedError,
    DomainError,
    GateRejectedError,
    HumanGateScope,
    LumenURI,
    PersonalAccountBlockedError,
    Platform,
    PostType,
    QuotaExceededError,
    SlotHoldState,
    SlotTransitionError,
    TextLimitError,
    assert_clean_public_text,
    require_strict_bool,
)

FORBIDDEN_DOMAIN_MODULES = {
    "alembic",
    "asyncio",
    "boto3",
    "botocore",
    "cryptography",
    "fastapi",
    "fastmcp",
    "httpx",
    "jwt",
    "os",
    "pathlib",
    "psycopg",
    "requests",
    "shutil",
    "socket",
    "sqlalchemy",
    "structlog",
    "subprocess",
    "tempfile",
    "typer",
    "urllib",
}


def test_domain_has_zero_io_imports() -> None:
    repo_root = Path(__file__).resolve().parents[2]
    domain_dir = repo_root / "src" / "lumen_social" / "domain"
    py_files = sorted(domain_dir.rglob("*.py"))
    assert len(py_files) >= 8
    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".", 1)[0]
                    assert top not in FORBIDDEN_DOMAIN_MODULES, f"{py_file}: {top}"
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                top = node.module.split(".", 1)[0]
                assert top not in FORBIDDEN_DOMAIN_MODULES, f"{py_file}: {top}"


@pytest.mark.parametrize("bad_value", ["false", "true", "0", "1", 0, 1, None, []])
def test_require_strict_bool_and_command_gates_reject_coercion(bad_value: object) -> None:
    with pytest.raises(TypeError):
        require_strict_bool(bad_value, field="approved")
    assert require_strict_bool(True, field="approved") is True
    assert require_strict_bool(False, field="approved") is False

    with pytest.raises(ValidationError):
        ApproveChannelLaunchCmd(channel_id=uuid4(), approved=cast(Any, bad_value))

    with pytest.raises(ValidationError):
        CommissionSlotCmd(
            slot_id=uuid4(),
            idempotency_key="comm-1",
            requires_paid_spend=cast(Any, bad_value),
        )

    with pytest.raises(ValidationError):
        SubmitDailiesDecisionCmd(
            dailies_review_id=uuid4(),
            decision=DailiesDecision.APPROVED,
            approve_first_five=cast(Any, bad_value),
        )

    with pytest.raises(ValidationError):
        RecallDeliveryCmd(
            delivery_id=uuid4(),
            reason="recall",
            delete_remote=cast(Any, bad_value),
        )

    with pytest.raises(ValidationError):
        ChannelSpec(
            slug="pointstat",
            display_name="Pointstat",
            draft_mode=cast(Any, bad_value),
        )


def test_personal_youtube_account_is_hard_blocked() -> None:
    assert "Gishant Singh" in BLOCKED_YT_TITLES

    for bad_title in ("Gishant Singh", "  gishant   SINGH ", "GISHANT SINGH"):
        with pytest.raises(PersonalAccountBlockedError):
            assert_safe_youtube_target(bad_title, "UC_any_test_id")

    with pytest.raises(PersonalAccountBlockedError):
        assert_safe_youtube_target("Demo Channel", "UC_any_test_id", handle="@gishantsingh")

    with pytest.raises(PersonalAccountBlockedError):
        assert_safe_youtube_target(
            "Pointstat",
            "UC_denied_001",
            blocked_channel_ids={"UC_denied_001"},
        )

    with pytest.raises(PersonalAccountBlockedError):
        assert_safe_youtube_target(
            "Pointstat",
            "UC_wrong_channel",
            expected_channel_id="UC_expected_channel",
        )

    # Clean non-personal channel passes.
    assert_safe_youtube_target(
        "Pointstat",
        "UC_expected_channel",
        handle="@pointstat",
        expected_channel_id="UC_expected_channel",
    )


def test_text_limits_refuse_oversized_copy_without_truncating() -> None:
    # Exact boundaries pass.
    validate_text_limits(Platform.YOUTUBE, title="t" * 100, text="d" * 5000)
    validate_text_limits(Platform.FACEBOOK, title="t" * 255, text="d" * 63206)
    validate_text_limits(Platform.INSTAGRAM, text="c" * 2200)
    validate_text_limits(Platform.THREADS, text="p" * 500)

    # Exceeding by 1 character fails closed with TextLimitError.
    with pytest.raises(TextLimitError, match="youtube title"):
        validate_text_limits(Platform.YOUTUBE, title="t" * 101)
    with pytest.raises(TextLimitError, match="youtube text"):
        validate_text_limits(Platform.YOUTUBE, text="d" * 5001)
    with pytest.raises(TextLimitError, match="facebook title"):
        validate_text_limits(Platform.FACEBOOK, title="t" * 256)
    with pytest.raises(TextLimitError, match="facebook text"):
        validate_text_limits(Platform.FACEBOOK, text="d" * 63207)
    with pytest.raises(TextLimitError, match="instagram text"):
        validate_text_limits(Platform.INSTAGRAM, text="c" * 2201)
    with pytest.raises(TextLimitError, match="threads text"):
        validate_text_limits(Platform.THREADS, text="p" * 501)


def test_remote_delete_failure_raises_delete_failed_error() -> None:
    assert_remote_delete_succeeded(True, platform=Platform.YOUTUBE, remote_post_id="vid_123")
    with pytest.raises(DeleteFailedError, match="vid_123"):
        assert_remote_delete_succeeded(
            False,
            platform=Platform.YOUTUBE,
            remote_post_id="vid_123",
            detail="HTTP 500",
        )
    with pytest.raises(TypeError):
        assert_remote_delete_succeeded(
            cast(Any, "false"),
            platform=Platform.YOUTUBE,
            remote_post_id="vid_123",
        )


def test_assert_clean_public_text_blocks_ai_attribution() -> None:
    clean = "Why 30-year fixed mortgages changed US housing supply after 1970"
    assert assert_clean_public_text(clean) == clean
    for bad in (
        "Generated by AI for educational purposes",
        "An AI-generated breakdown of orbital launches",
        "Voiceover created with ElevenLabs and Gemini",
        "Rendered via Google Flow and Veo 3",
        "Scripted using Claude and ChatGPT",
    ):
        with pytest.raises(GateRejectedError):
            assert_clean_public_text(bad)

    with pytest.raises(GateRejectedError):
        ApprovePublicReplyCmd(
            comment_thread_id=uuid4(),
            reply_text="Thanks! This clip was made with AI.",
            approved=True,
        )


def test_lumen_uri_parses_bible_cas_studio_and_rejects_paths_and_urls() -> None:
    bible_uri = LumenURI.parse("lumen://bible/pointstat/brand/tokens@v2")
    assert bible_uri.namespace == "bible"
    assert bible_uri.owner == "pointstat"
    assert bible_uri.kind == "brand"
    assert bible_uri.slug == "tokens"
    assert bible_uri.selector == "v2"
    assert bible_uri.digest is None

    digest = "a" * 64
    cas_uri = LumenURI.parse(f"lumen://cas/sha256/{digest}")
    assert cas_uri.namespace == "cas"
    assert cas_uri.digest == digest
    assert cas_uri.slug == digest

    cas_short = LumenURI.parse(f"lumen://cas/{digest}")
    assert cas_short.namespace == "cas"
    assert cas_short.digest == digest

    studio_uri = LumenURI.parse("lumen://studio/faceless/archetype/bar-race@hero")
    assert studio_uri.namespace == "studio"

    # BibleVersionSpec rejects non-bible namespace.
    with pytest.raises(ValidationError):
        BibleVersionSpec(version_num=1, uri=cas_uri, content_sha256=digest)

    invalid_inputs = (
        r"X:\media\clip.mp4",
        "/srv/lumen/media/clip.mp4",
        "https://example.com/media/clip.mp4",
        "550e8400-e29b-41d4-a716-446655440000",
        "lumen://bible/pointstat/../secret@v1",
        "lumen://cas/sha256/not-a-hex-digest",
        "lumen://unknown/a/b/c@v1",
    )
    for raw in invalid_inputs:
        with pytest.raises(ValueError):
            LumenURI.parse(raw)


def test_t6h_slot_shield_protects_commissioned_reworking_locked_and_booked() -> None:
    expected_shielded = {"commissioned", "reworking", "locked", "booked"}
    assert expected_shielded == HOLD_STATES_SHIELDED_FROM_T6H

    now = datetime(2026, 12, 18, 10, 0, tzinfo=UTC)
    inside_t6h = now + timedelta(hours=4)
    outside_t6h = now + timedelta(hours=8)

    # Shielded states are NEVER released even inside T-6h.
    for shielded in (
        SlotHoldState.COMMISSIONED,
        SlotHoldState.REWORKING,
        SlotHoldState.LOCKED,
        SlotHoldState.BOOKED,
    ):
        assert can_auto_release_slot(shielded, inside_t6h, now=now) is False
        with pytest.raises(SlotTransitionError, match="shielded"):
            assert_slot_can_auto_release(shielded, inside_t6h, now=now)

    # Unshielded OPEN slot inside T-6h CAN auto-release; outside T-6h CANNOT.
    assert can_auto_release_slot(SlotHoldState.OPEN, inside_t6h, now=now) is True
    assert_slot_can_auto_release(SlotHoldState.OPEN, inside_t6h, now=now)

    assert can_auto_release_slot(SlotHoldState.OPEN, outside_t6h, now=now) is False
    with pytest.raises(SlotTransitionError, match="outside"):
        assert_slot_can_auto_release(SlotHoldState.OPEN, outside_t6h, now=now)

    assert can_auto_release_slot(SlotHoldState.RELEASED, inside_t6h, now=now) is False

    # Naive datetime fails closed.
    with pytest.raises(ValueError, match="timezone-aware"):
        can_auto_release_slot(SlotHoldState.OPEN, datetime(2026, 12, 18, 12, 0), now=now)

    # Legal vs illegal slot hold transitions.
    assert assert_slot_transition(SlotHoldState.OPEN, SlotHoldState.COMMISSIONED) == (
        SlotHoldState.COMMISSIONED
    )
    with pytest.raises(SlotTransitionError):
        assert_slot_transition(SlotHoldState.OPEN, SlotHoldState.BOOKED)


def test_pacific_time_quota_caps_and_day_boundary() -> None:
    assert PACIFIC_DAILY_QUOTA_CAPS == {
        "yt_uploads": 100,
        "yt_units": 10000,
        "ig_publish": 50,
        "threads_publish": 250,
    }

    # Standard Time (PST = UTC-8): 07:30 UTC on Dec 18 is still Dec 17 23:30 PT.
    before_pt_midnight = datetime(2026, 12, 18, 7, 30, tzinfo=UTC)
    after_pt_midnight = datetime(2026, 12, 18, 8, 30, tzinfo=UTC)
    assert current_pt_date_str(before_pt_midnight) == "2026-12-17"
    assert current_pt_date_str(after_pt_midnight) == "2026-12-18"

    for bucket, cap in PACIFIC_DAILY_QUOTA_CAPS.items():
        ok = check_pacific_quota(bucket_name=bucket, used=cap - 1, cost=1, now=after_pt_midnight)
        assert ok.allowed is True
        assert ok.remaining == 1
        assert ok.bucket_date_pt == "2026-12-18"

        assert_pacific_quota(bucket_name=bucket, used=cap - 1, cost=1, now=after_pt_midnight)

        with pytest.raises(QuotaExceededError):
            assert_pacific_quota(bucket_name=bucket, used=cap, cost=1, now=after_pt_midnight)


def test_channel_sunset_rule_90_days_and_three_consecutive_loss_months() -> None:
    # Healthy at day 89 without monetization trend.
    ev_89 = evaluate_channel_sunset(days_live=89, trending_toward_monetization=False)
    assert ev_89.recommend_sunset is False
    assert ev_89.reason == SunsetReason.NONE

    # Day 90 without monetization trend -> sunset recommended.
    ev_90 = evaluate_channel_sunset(days_live=90, trending_toward_monetization=False)
    assert ev_90.recommend_sunset is True
    assert ev_90.reason == SunsetReason.NOT_TRENDING_TOWARD_MONETIZATION_90D

    # Day 120 trending toward monetization with healthy P&L -> no sunset.
    ev_trending = evaluate_channel_sunset(days_live=120, trending_toward_monetization=True)
    assert ev_trending.recommend_sunset is False

    # 2 consecutive loss months -> no sunset yet.
    two_losses = [
        MonthlyPnL(year_month="2026-10", revenue_usd=Decimal("10"), spend_usd=Decimal("50")),
        MonthlyPnL(year_month="2026-11", revenue_usd=Decimal("20"), spend_usd=Decimal("40")),
    ]
    ev_2mo = evaluate_channel_sunset(
        days_live=60,
        trending_toward_monetization=True,
        monthly_pnl=two_losses,
    )
    assert ev_2mo.recommend_sunset is False
    assert ev_2mo.consecutive_loss_months == 2

    # 3 consecutive loss months -> sunset recommended even if trending and < 90d.
    three_losses = [
        *two_losses,
        MonthlyPnL(year_month="2026-12", revenue_usd=Decimal("30"), spend_usd=Decimal("35")),
    ]
    ev_3mo = evaluate_channel_sunset(
        days_live=60,
        trending_toward_monetization=True,
        monthly_pnl=three_losses,
    )
    assert ev_3mo.recommend_sunset is True
    assert ev_3mo.reason == SunsetReason.THREE_CONSECUTIVE_LOSS_MONTHS
    assert ev_3mo.consecutive_loss_months == 3

    # Recovery month resets trailing loss streak; break-even ($0/$0) is not a loss.
    recovered = [
        *three_losses,
        MonthlyPnL(year_month="2027-01", revenue_usd=Decimal("50"), spend_usd=Decimal("50")),
    ]
    ev_rec = evaluate_channel_sunset(
        days_live=60,
        trending_toward_monetization=True,
        monthly_pnl=recovered,
    )
    assert ev_rec.recommend_sunset is False
    assert ev_rec.consecutive_loss_months == 0

    # Both rules triggered simultaneously.
    ev_both = evaluate_channel_sunset(
        days_live=95,
        trending_toward_monetization=False,
        monthly_pnl=three_losses,
    )
    assert ev_both.recommend_sunset is True
    assert ev_both.reason == SunsetReason.BOTH

    # Strict bool enforced.
    with pytest.raises(TypeError):
        evaluate_channel_sunset(
            days_live=95,
            trending_toward_monetization=cast(Any, "false"),
        )


def test_episode_grouped_dailies_card_and_human_gate_wall() -> None:
    digest = "b" * 64
    card = DailiesCard(
        slot_id=uuid4(),
        channel_slug="pointstat",
        commission_order_id=uuid4(),
        deliverable_version=1,
        deliverable_digest_sha256=digest,
        episode_title="Global Battery Prices Since 2010",
        episode_caption="Lithium-ion pack prices dropped over 80%.",
        scheduled_for=datetime(2026, 12, 19, 12, 0, tzinfo=UTC),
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
                title="Global Battery Prices Since 2010",
                text="Lithium-ion pack prices dropped over 80%.",
            ),
            PlatformPostPreview(
                platform=Platform.INSTAGRAM,
                post_type=PostType.INSTAGRAM_REEL,
                text="Lithium-ion pack prices dropped over 80%.",
            ),
        ),
    )
    assert validate_dailies_card(card) == card

    # Duplicate platform on one card violates 1 Card = 1 Post per platform.
    with pytest.raises(ValidationError, match="1 Card = 1 Post"):
        DailiesCard(
            slot_id=uuid4(),
            channel_slug="pointstat",
            commission_order_id=uuid4(),
            deliverable_version=1,
            deliverable_digest_sha256=digest,
            episode_title="Battery Prices",
            scheduled_for=datetime(2026, 12, 19, 12, 0, tzinfo=UTC),
            assets=card.assets,
            platform_targets=(
                PlatformPostPreview(
                    platform=Platform.YOUTUBE,
                    post_type=PostType.YOUTUBE_SHORT,
                    title="Cut A",
                ),
                PlatformPostPreview(
                    platform=Platform.YOUTUBE,
                    post_type=PostType.YOUTUBE_VIDEO,
                    title="Cut B",
                ),
            ),
        )

    assert (
        assert_dailies_decision_transition(DailiesDecision.PENDING, DailiesDecision.APPROVED)
        == DailiesDecision.APPROVED
    )
    with pytest.raises(DomainError):
        assert_dailies_decision_transition(
            DailiesDecision.APPROVED, DailiesDecision.CHANGES_REQUESTED
        )

    # Human gate wall: agent actor NEVER satisfies human:* even if scope string is present.
    agent_actor = VerifiedActor(
        actor_id="agent-planner",
        actor_kind=ActorKind.AGENT,
        scopes=frozenset({HumanGateScope.APPROVE_DAILIES.value}),
    )
    assert agent_actor.has_human_scope(HumanGateScope.APPROVE_DAILIES) is False
    with pytest.raises(GateRejectedError):
        assert_human_gate(agent_actor, HumanGateScope.APPROVE_DAILIES)

    human_actor = VerifiedActor(
        actor_id="operator-primary",
        actor_kind=ActorKind.HUMAN,
        scopes=frozenset({HumanGateScope.APPROVE_DAILIES.value}),
    )
    assert_human_gate(human_actor, HumanGateScope.APPROVE_DAILIES)


def test_channel_lifecycle_first_five_and_recipe_dag_validation() -> None:
    assert (
        assert_channel_transition(
            ChannelLifecycleState.INCUBATING,
            ChannelLifecycleState.LAUNCH_PENDING_APPROVAL,
        )
        == ChannelLifecycleState.LAUNCH_PENDING_APPROVAL
    )
    with pytest.raises(ChannelLifecycleError):
        assert_channel_transition(ChannelLifecycleState.INCUBATING, ChannelLifecycleState.ACTIVE)

    assert requires_first_five_human_gate(ChannelLifecycleState.FIRST_FIVE_GATED, 4) is True
    with pytest.raises(GateRejectedError):
        assert_channel_can_publish(
            ChannelLifecycleState.FIRST_FIVE_GATED,
            published_count=4,
            has_first_five_approval=False,
        )
    assert_channel_can_publish(
        ChannelLifecycleState.FIRST_FIVE_GATED,
        published_count=4,
        has_first_five_approval=True,
    )
    assert (
        next_lifecycle_after_publish(ChannelLifecycleState.FIRST_FIVE_GATED, 5)
        == ChannelLifecycleState.ACTIVE
    )

    ordered = validate_format_recipe_steps(
        [
            ChannelRecipeStepSpec(step_key="assemble", studio_slug="finishing", depends_on=["gen"]),
            ChannelRecipeStepSpec(step_key="gen", studio_slug="faceless-data"),
        ]
    )
    assert [s.step_key for s in ordered] == ["gen", "assemble"]

    with pytest.raises(ValueError, match="Cycle"):
        validate_format_recipe_steps(
            [
                ChannelRecipeStepSpec(step_key="a", studio_slug="s1", depends_on=["b"]),
                ChannelRecipeStepSpec(step_key="b", studio_slug="s2", depends_on=["a"]),
            ]
        )

    # ScheduleDeliveryCmd enforces Platform/PostType + LumenURI + text limits.
    with pytest.raises(ValidationError):
        ScheduleDeliveryCmd(
            slot_id=uuid4(),
            social_account_id=uuid4(),
            platform=Platform.YOUTUBE,
            post_type=PostType.INSTAGRAM_REEL,
            idempotency_key="del-bad-type",
        )
