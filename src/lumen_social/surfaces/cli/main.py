from __future__ import annotations

import asyncio
import json
import sys
from collections.abc import Callable, Coroutine
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Any, NoReturn
from uuid import UUID

import typer
from pydantic import BaseModel, ValidationError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from lumen_social.app.bus import SocialCommandBus
from lumen_social.domain.analytics import AnalyticsSnapshotSpec
from lumen_social.domain.commands import (
    ApproveChannelLaunchCmd,
    ApprovePublicReplyCmd,
    CommissionSlotCmd,
    CreateBibleVersionCmd,
    CreateChannelCmd,
    CreateSlotCmd,
    RecallDeliveryCmd,
    ScheduleDeliveryCmd,
    SubmitDailiesDecisionCmd,
    VerifiedActor,
)
from lumen_social.domain.publishing import current_pt_date
from lumen_social.domain.types import (
    AccountStatus,
    ChannelLifecycleError,
    DailiesDecision,
    DeleteFailedError,
    GateRejectedError,
    HumanGateScope,
    PersonalAccountBlockedError,
    Platform,
    Provider,
    PublisherBackend,
    QuotaExceededError,
    SlotHoldState,
    SlotTransitionError,
    TextLimitError,
)
from lumen_social.infra.auth.tokens import TokenService
from lumen_social.infra.config import Settings, load_settings
from lumen_social.infra.crypto import TokenCipher
from lumen_social.infra.db.engine import create_engine_and_sessionmaker
from lumen_social.infra.db.models import QuotaBucketRow, utcnow
from lumen_social.infra.db.repositories import UnitOfWork
from lumen_social.sdk import PluginKind, PluginRegistry
from lumen_social.surfaces.api.main import create_app
from lumen_social.surfaces.mcp.server import export_mcp_tool_contracts

EXIT_OK = 0
EXIT_VALIDATION = 2
EXIT_AUTH_GATE = 3
EXIT_QUOTA = 4
EXIT_PLATFORM_DB = 5

app = typer.Typer(name="lumen-social", help="Lumen Social Network & Distribution CLI")
channels_app = typer.Typer(help="Manage sovereign channels, recipes, and Creative Bibles")
slots_app = typer.Typer(help="Manage recurring open slots, T-6h sweeps, and commissions")
dailies_app = typer.Typer(help="Review Episode-Grouped Dailies and first-five gates")
deliveries_app = typer.Typer(help="Schedule deliveries and execute atomic recalls")
accounts_app = typer.Typer(help="Link and inspect encrypted social accounts")
quota_app = typer.Typer(help="Inspect and debit Pacific Time daily API quotas")
analytics_app = typer.Typer(help="Record analytics snapshots and evaluate 90d/3mo sunset rules")
comments_app = typer.Typer(help="Queue comment reply drafts and execute human public-reply gates")
plugins_app = typer.Typer(help="Inspect discovered Lumen Social plugins and manifests")

app.add_typer(channels_app, name="channels")
app.add_typer(slots_app, name="slots")
app.add_typer(dailies_app, name="dailies")
app.add_typer(deliveries_app, name="deliveries")
app.add_typer(accounts_app, name="accounts")
app.add_typer(quota_app, name="quota")
app.add_typer(analytics_app, name="analytics")
app.add_typer(comments_app, name="comments")
app.add_typer(plugins_app, name="plugins")


def _run_async[T](coro: Coroutine[Any, Any, T]) -> T:
    loop_factory = asyncio.SelectorEventLoop if sys.platform == "win32" else None
    return asyncio.run(coro, loop_factory=loop_factory)


def _exit_code_for_error(exc: BaseException) -> int:
    if isinstance(exc, PersonalAccountBlockedError):
        return EXIT_VALIDATION
    if isinstance(exc, TextLimitError):
        return EXIT_VALIDATION
    if isinstance(exc, QuotaExceededError):
        return EXIT_QUOTA
    if isinstance(exc, DeleteFailedError):
        return EXIT_PLATFORM_DB
    if isinstance(exc, GateRejectedError):
        return EXIT_AUTH_GATE
    if isinstance(
        exc,
        (
            ValidationError,
            ValueError,
            TypeError,
            LookupError,
            ChannelLifecycleError,
            SlotTransitionError,
            json.JSONDecodeError,
        ),
    ):
        return EXIT_VALIDATION
    if isinstance(exc, (SQLAlchemyError, OSError, RuntimeError)):
        return EXIT_PLATFORM_DB
    return EXIT_PLATFORM_DB


def _fail(message: str, *, code: int, cause: BaseException | None = None) -> NoReturn:
    typer.echo(json.dumps({"error": message, "exit_code": code}), err=True)
    raise typer.Exit(code=code) from cause


def _emit(payload: object, *, as_json: bool = True) -> None:
    if as_json:
        typer.echo(json.dumps(payload, indent=2, default=str))
    else:
        typer.echo(str(payload))


def _verify_actor(
    token: str,
    jwt_secret: str | None = None,
    *,
    required_human_scope: HumanGateScope | None = None,
) -> VerifiedActor:
    try:
        secret = jwt_secret or load_settings().jwt_secret.get_secret_value()
        tokens = TokenService(secret)
        actor = tokens.verify_token(token)
        if required_human_scope is not None and not actor.has_human_scope(required_human_scope):
            raise GateRejectedError(f"Human actor with {required_human_scope.value} scope required")
        return actor
    except Exception as exc:
        _fail(str(exc), code=_exit_code_for_error(exc), cause=exc)


def _read_json_input(spec_file: Path | None, spec_json: str | None) -> dict[str, Any]:
    if (spec_file is None) == (spec_json is None):
        _fail("Provide exactly one of --spec-file or --spec-json", code=EXIT_VALIDATION)
    try:
        raw_text = (
            spec_file.read_text(encoding="utf-8") if spec_file is not None else (spec_json or "")
        )
        parsed = json.loads(raw_text)
    except (OSError, json.JSONDecodeError) as exc:
        _fail(f"Invalid JSON input: {exc}", code=EXIT_VALIDATION, cause=exc)
    if not isinstance(parsed, dict):
        _fail("JSON payload must be a JSON object", code=EXIT_VALIDATION)
    return parsed


def _validate_model[ModelT: BaseModel](model_cls: type[ModelT], payload: dict[str, Any]) -> ModelT:
    try:
        return model_cls.model_validate(payload)
    except Exception as exc:
        _fail(str(exc), code=_exit_code_for_error(exc), cause=exc)


def _run_with_bus[T](
    fn: Callable[[SocialCommandBus, UnitOfWork], Coroutine[Any, Any, T]],
) -> T:
    try:
        settings = load_settings()
    except Exception as exc:
        _fail(str(exc), code=_exit_code_for_error(exc), cause=exc)

    async def _runner() -> T:
        engine, sessionmaker = create_engine_and_sessionmaker(settings)
        cipher = TokenCipher(settings.fernet_key)
        bus = SocialCommandBus(sessionmaker, cipher=cipher)
        try:
            async with UnitOfWork(sessionmaker) as uow:
                return await fn(bus, uow)
        finally:
            await engine.dispose()

    try:
        return _run_async(_runner())
    except typer.Exit:
        raise
    except Exception as exc:
        _fail(str(exc), code=_exit_code_for_error(exc), cause=exc)


# ------------------------------------------------------------------
# channels
# ------------------------------------------------------------------


@channels_app.command("list")
def channels_list_cmd(
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """List registered channels."""
    rows = _run_with_bus(lambda bus, _uow: bus.list_channels())
    _emit(
        [
            {
                "id": str(r.id),
                "slug": r.slug,
                "display_name": r.display_name,
                "lifecycle_state": r.lifecycle_state,
                "publisher_backend": r.publisher_backend,
                "published_count": r.published_count,
            }
            for r in rows
        ],
        as_json=as_json,
    )


@channels_app.command("create")
def channels_create_cmd(
    slug: Annotated[str, typer.Option("--slug")],
    display_name: Annotated[str, typer.Option("--display-name")],
    token: Annotated[str, typer.Option("--token", envvar="LUMEN_SOCIAL_AUTH_TOKEN")],
    jwt_secret: Annotated[
        str | None, typer.Option("--jwt-secret", envvar="LUMEN_SOCIAL_JWT_SECRET")
    ] = None,
    niche: Annotated[str, typer.Option("--niche")] = "",
    timezone: Annotated[str, typer.Option("--timezone")] = "Asia/Kolkata",
    backend: Annotated[PublisherBackend, typer.Option("--backend")] = PublisherBackend.POSTSYNCER,
    ai_disclosure: Annotated[bool, typer.Option("--ai-disclosure/--no-ai-disclosure")] = False,
    draft_mode: Annotated[bool, typer.Option("--draft-mode/--live-mode")] = True,
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Create a new incubating channel."""
    actor = _verify_actor(token, jwt_secret)
    cmd = _validate_model(
        CreateChannelCmd,
        {
            "slug": slug,
            "display_name": display_name,
            "niche": niche,
            "timezone": timezone,
            "publisher_backend": backend,
            "ai_disclosure_default": ai_disclosure,
            "draft_mode": draft_mode,
        },
    )
    row = _run_with_bus(lambda bus, _uow: bus.create_channel(actor, cmd))
    _emit(
        {
            "id": str(row.id),
            "slug": row.slug,
            "display_name": row.display_name,
            "lifecycle_state": row.lifecycle_state,
            "publisher_backend": row.publisher_backend,
        },
        as_json=as_json,
    )


@channels_app.command("approve-launch")
def channels_approve_launch_cmd(
    channel_id: Annotated[UUID, typer.Argument(help="Channel UUID")],
    token: Annotated[str, typer.Option("--token", envvar="LUMEN_SOCIAL_AUTH_TOKEN")],
    approved: Annotated[bool | None, typer.Option("--approved/--rejected")] = None,
    jwt_secret: Annotated[
        str | None, typer.Option("--jwt-secret", envvar="LUMEN_SOCIAL_JWT_SECRET")
    ] = None,
    note: Annotated[str, typer.Option("--note")] = "",
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Execute the human-only channel launch approval gate."""
    if approved is None:
        _fail("Explicit --approved or --rejected flag is required", code=EXIT_VALIDATION)
    actor = _verify_actor(token, jwt_secret, required_human_scope=HumanGateScope.APPROVE_LAUNCH)
    row = _run_with_bus(
        lambda bus, _uow: bus.approve_launch(
            actor,
            ApproveChannelLaunchCmd(channel_id=channel_id, approved=approved, note=note),
        )
    )
    _emit(
        {
            "id": str(row.id),
            "slug": row.slug,
            "lifecycle_state": row.lifecycle_state,
            "launch_approved_by": row.launch_approved_by,
        },
        as_json=as_json,
    )


@channels_app.command("pin-bible")
def channels_pin_bible_cmd(
    channel_id: Annotated[UUID, typer.Argument(help="Channel UUID")],
    entity_kind: Annotated[str, typer.Option("--kind")],
    slug: Annotated[str, typer.Option("--slug")],
    display_name: Annotated[str, typer.Option("--display-name")],
    content_sha256: Annotated[str, typer.Option("--sha256")],
    token: Annotated[str, typer.Option("--token", envvar="LUMEN_SOCIAL_AUTH_TOKEN")],
    jwt_secret: Annotated[
        str | None, typer.Option("--jwt-secret", envvar="LUMEN_SOCIAL_JWT_SECRET")
    ] = None,
    payload_json: Annotated[str, typer.Option("--payload-json")] = "{}",
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Pin an immutable Creative Bible version under lumen://bible/..."""
    actor = _verify_actor(token, jwt_secret)
    try:
        parsed_payload = json.loads(payload_json)
        if not isinstance(parsed_payload, dict):
            raise ValueError("--payload-json must be a JSON object")
    except Exception as exc:
        _fail(str(exc), code=EXIT_VALIDATION, cause=exc)
    cmd = _validate_model(
        CreateBibleVersionCmd,
        {
            "channel_id": str(channel_id),
            "entity_kind": entity_kind,
            "slug": slug,
            "display_name": display_name,
            "content_sha256": content_sha256,
            "payload": parsed_payload,
        },
    )
    entity, version = _run_with_bus(lambda bus, _uow: bus.pin_bible_entity(actor, cmd))
    _emit(
        {
            "entity_id": str(entity.id),
            "version_id": str(version.id),
            "version_num": version.version_num,
            "uri": version.uri,
            "content_sha256": version.content_sha256,
        },
        as_json=as_json,
    )


# ------------------------------------------------------------------
# slots
# ------------------------------------------------------------------


@slots_app.command("list")
def slots_list_cmd(
    channel_id: Annotated[UUID, typer.Option("--channel-id")],
    hold_state: Annotated[SlotHoldState | None, typer.Option("--hold-state")] = None,
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """List slots for a channel."""
    rows = _run_with_bus(lambda _bus, uow: uow.slots.list_slots(channel_id, hold_state=hold_state))
    _emit(
        [
            {
                "id": str(r.id),
                "slot_key": r.slot_key,
                "hold_state": r.hold_state,
                "scheduled_for": r.scheduled_for.isoformat(),
                "target_platforms": list(r.target_platforms),
            }
            for r in rows
        ],
        as_json=as_json,
    )


@slots_app.command("open")
def slots_open_cmd(
    channel_id: Annotated[UUID, typer.Option("--channel-id")],
    slot_key: Annotated[str, typer.Option("--slot-key")],
    scheduled_for: Annotated[str, typer.Option("--scheduled-for")],
    platform: Annotated[list[Platform], typer.Option("--platform")],
    token: Annotated[str, typer.Option("--token", envvar="LUMEN_SOCIAL_AUTH_TOKEN")],
    jwt_secret: Annotated[
        str | None, typer.Option("--jwt-secret", envvar="LUMEN_SOCIAL_JWT_SECRET")
    ] = None,
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Open a recurring scheduled slot."""
    actor = _verify_actor(token, jwt_secret)
    cmd = _validate_model(
        CreateSlotCmd,
        {
            "channel_id": str(channel_id),
            "slot_key": slot_key,
            "scheduled_for": scheduled_for,
            "target_platforms": platform,
        },
    )
    row = _run_with_bus(lambda bus, _uow: bus.open_slot(actor, cmd))
    _emit(
        {
            "id": str(row.id),
            "slot_key": row.slot_key,
            "hold_state": row.hold_state,
            "scheduled_for": row.scheduled_for.isoformat(),
        },
        as_json=as_json,
    )


@slots_app.command("t6h-sweep")
def slots_t6h_sweep_cmd(
    token: Annotated[str, typer.Option("--token", envvar="LUMEN_SOCIAL_AUTH_TOKEN")],
    jwt_secret: Annotated[
        str | None, typer.Option("--jwt-secret", envvar="LUMEN_SOCIAL_JWT_SECRET")
    ] = None,
    now: Annotated[str | None, typer.Option("--now")] = None,
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Run the T-6h slot sweeper (shields commissioned/reworking/locked/booked slots)."""
    actor = _verify_actor(token, jwt_secret)
    try:
        parsed_now = datetime.fromisoformat(now) if now else None
    except ValueError as exc:
        _fail(str(exc), code=EXIT_VALIDATION, cause=exc)
    released = _run_with_bus(lambda bus, _uow: bus.run_t6h_sweeper(actor, now=parsed_now))
    _emit(
        {
            "released_count": len(released),
            "released_slot_keys": [r.slot_key for r in released],
        },
        as_json=as_json,
    )


@slots_app.command("commission")
def slots_commission_cmd(
    slot_id: Annotated[UUID, typer.Argument(help="Slot UUID")],
    idempotency_key: Annotated[str, typer.Option("--idempotency-key")],
    token: Annotated[str, typer.Option("--token", envvar="LUMEN_SOCIAL_AUTH_TOKEN")],
    jwt_secret: Annotated[
        str | None, typer.Option("--jwt-secret", envvar="LUMEN_SOCIAL_JWT_SECRET")
    ] = None,
    brief_json: Annotated[str, typer.Option("--brief-json")] = "{}",
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Commission an open slot to Lumen Studio."""
    actor = _verify_actor(token, jwt_secret)
    try:
        parsed_brief = json.loads(brief_json)
        if not isinstance(parsed_brief, dict):
            raise ValueError("--brief-json must be a JSON object")
    except Exception as exc:
        _fail(str(exc), code=EXIT_VALIDATION, cause=exc)
    cmd = _validate_model(
        CommissionSlotCmd,
        {
            "slot_id": str(slot_id),
            "idempotency_key": idempotency_key,
            "brief": parsed_brief,
        },
    )
    order = _run_with_bus(lambda bus, _uow: bus.commission_slot(actor, cmd))
    _emit(
        {
            "id": str(order.id),
            "slot_id": str(order.slot_id),
            "idempotency_key": order.idempotency_key,
            "status": order.status,
        },
        as_json=as_json,
    )


# ------------------------------------------------------------------
# dailies
# ------------------------------------------------------------------


@dailies_app.command("list")
def dailies_list_cmd(
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """List pending Episode-Grouped Dailies cards."""
    rows = _run_with_bus(lambda _bus, uow: uow.dailies.list_pending())
    _emit(
        [
            {
                "id": str(r.id),
                "slot_id": str(r.slot_id),
                "commission_order_id": str(r.commission_order_id),
                "deliverable_version": r.deliverable_version,
                "decision": r.decision,
                "first_five_approved": r.first_five_approved,
            }
            for r in rows
        ],
        as_json=as_json,
    )


@dailies_app.command("approve")
def dailies_approve_cmd(
    dailies_review_id: Annotated[UUID, typer.Argument(help="DailiesReview UUID")],
    token: Annotated[str, typer.Option("--token", envvar="LUMEN_SOCIAL_AUTH_TOKEN")],
    approved: Annotated[bool | None, typer.Option("--approved/--rejected")] = None,
    approve_first_five: Annotated[
        bool, typer.Option("--approve-first-five/--no-approve-first-five")
    ] = False,
    note: Annotated[str, typer.Option("--note")] = "",
    jwt_secret: Annotated[
        str | None, typer.Option("--jwt-secret", envvar="LUMEN_SOCIAL_JWT_SECRET")
    ] = None,
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Execute the human-only Dailies approval gate."""
    if approved is None:
        _fail("Explicit --approved or --rejected flag is required", code=EXIT_VALIDATION)
    actor = _verify_actor(token, jwt_secret, required_human_scope=HumanGateScope.APPROVE_DAILIES)
    if approve_first_five:
        _verify_actor(token, jwt_secret, required_human_scope=HumanGateScope.APPROVE_FIRST_FIVE)
    decision = DailiesDecision.APPROVED if approved else DailiesDecision.CHANGES_REQUESTED
    row = _run_with_bus(
        lambda bus, _uow: bus.approve_dailies(
            actor,
            SubmitDailiesDecisionCmd(
                dailies_review_id=dailies_review_id,
                decision=decision,
                note=note,
                approve_first_five=approve_first_five,
            ),
        )
    )
    _emit(
        {
            "id": str(row.id),
            "decision": row.decision,
            "first_five_approved": row.first_five_approved,
        },
        as_json=as_json,
    )


@dailies_app.command("first-five")
def dailies_first_five_cmd(
    channel_id: Annotated[UUID, typer.Option("--channel-id")],
    dailies_review_id: Annotated[UUID, typer.Option("--dailies-review-id")],
    token: Annotated[str, typer.Option("--token", envvar="LUMEN_SOCIAL_AUTH_TOKEN")],
    approved: Annotated[bool | None, typer.Option("--approved/--rejected")] = None,
    note: Annotated[str, typer.Option("--note")] = "",
    jwt_secret: Annotated[
        str | None, typer.Option("--jwt-secret", envvar="LUMEN_SOCIAL_JWT_SECRET")
    ] = None,
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Execute the human-only first-five publish gate."""
    if approved is None:
        _fail("Explicit --approved or --rejected flag is required", code=EXIT_VALIDATION)
    actor = _verify_actor(token, jwt_secret, required_human_scope=HumanGateScope.APPROVE_FIRST_FIVE)
    channel, review = _run_with_bus(
        lambda bus, _uow: bus.approve_first_five(
            actor,
            channel_id=channel_id,
            dailies_review_id=dailies_review_id,
            approved=approved,
            note=note,
        )
    )
    _emit(
        {
            "channel_id": str(channel.id),
            "lifecycle_state": channel.lifecycle_state,
            "published_count": channel.published_count,
            "first_five_approved": review.first_five_approved,
        },
        as_json=as_json,
    )


# ------------------------------------------------------------------
# deliveries
# ------------------------------------------------------------------


@deliveries_app.command("list")
def deliveries_list_cmd(
    slot_id: Annotated[UUID, typer.Option("--slot-id")],
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """List deliveries for a slot."""
    rows = _run_with_bus(lambda _bus, uow: uow.deliveries.list_for_slot(slot_id))
    _emit(
        [
            {
                "id": str(r.id),
                "platform": r.platform,
                "post_type": r.post_type,
                "state": r.state,
                "remote_post_id": r.remote_post_id,
            }
            for r in rows
        ],
        as_json=as_json,
    )


@deliveries_app.command("schedule")
def deliveries_schedule_cmd(
    token: Annotated[str, typer.Option("--token", envvar="LUMEN_SOCIAL_AUTH_TOKEN")],
    dailies_review_id: Annotated[UUID, typer.Option("--dailies-review-id")],
    jwt_secret: Annotated[
        str | None, typer.Option("--jwt-secret", envvar="LUMEN_SOCIAL_JWT_SECRET")
    ] = None,
    spec_file: Annotated[Path | None, typer.Option("--spec-file")] = None,
    spec_json: Annotated[str | None, typer.Option("--spec-json")] = None,
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Schedule a validated delivery after Dailies and first-five gates clear."""
    actor = _verify_actor(token, jwt_secret)
    cmd = _validate_model(ScheduleDeliveryCmd, _read_json_input(spec_file, spec_json))
    row = _run_with_bus(
        lambda bus, _uow: bus.schedule_delivery(actor, cmd, dailies_review_id=dailies_review_id)
    )
    _emit(
        {
            "id": str(row.id),
            "slot_id": str(row.slot_id),
            "platform": row.platform,
            "state": row.state,
            "idempotency_key": row.idempotency_key,
        },
        as_json=as_json,
    )


@deliveries_app.command("atomic-recall")
def deliveries_atomic_recall_cmd(
    delivery_id: Annotated[UUID, typer.Argument(help="Delivery UUID")],
    reason: Annotated[str, typer.Option("--reason")],
    token: Annotated[str, typer.Option("--token", envvar="LUMEN_SOCIAL_AUTH_TOKEN")],
    delete_remote: Annotated[bool, typer.Option("--delete-remote/--local-only")] = True,
    jwt_secret: Annotated[
        str | None, typer.Option("--jwt-secret", envvar="LUMEN_SOCIAL_JWT_SECRET")
    ] = None,
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Recall a delivery atomically, halting loudly with exit 5 on remote delete failure."""
    actor = _verify_actor(token, jwt_secret)
    cmd = _validate_model(
        RecallDeliveryCmd,
        {"delivery_id": str(delivery_id), "reason": reason, "delete_remote": delete_remote},
    )
    delivery, slot = _run_with_bus(lambda bus, _uow: bus.atomic_recall(actor, cmd))
    _emit(
        {
            "delivery_id": str(delivery.id),
            "state": delivery.state,
            "slot_hold_state": slot.hold_state,
            "slot_scheduled_for": slot.scheduled_for.isoformat(),
        },
        as_json=as_json,
    )


# ------------------------------------------------------------------
# accounts
# ------------------------------------------------------------------


@accounts_app.command("list")
def accounts_list_cmd(
    channel_id: Annotated[UUID, typer.Option("--channel-id")],
    fail_on_reauth: Annotated[bool, typer.Option("--fail-on-reauth/--no-fail-on-reauth")] = False,
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """List social accounts for a channel (never prints credentials)."""
    rows = _run_with_bus(lambda _bus, uow: uow.accounts.list_for_channel(channel_id))
    if fail_on_reauth and any(r.status == AccountStatus.NEEDS_REAUTH.value for r in rows):
        _fail("One or more accounts require re-authentication", code=EXIT_AUTH_GATE)
    _emit(
        [
            {
                "id": str(r.id),
                "platform": r.platform,
                "provider": r.provider,
                "external_account_id": r.external_account_id,
                "display_name": r.display_name,
                "status": r.status,
            }
            for r in rows
        ],
        as_json=as_json,
    )


@accounts_app.command("link")
def accounts_link_cmd(
    channel_id: Annotated[UUID, typer.Option("--channel-id")],
    platform: Annotated[Platform, typer.Option("--platform")],
    provider: Annotated[Provider, typer.Option("--provider")],
    external_account_id: Annotated[str, typer.Option("--external-account-id")],
    display_name: Annotated[str, typer.Option("--display-name")],
    credentials_json: Annotated[str, typer.Option("--credentials-json")],
    token: Annotated[str, typer.Option("--token", envvar="LUMEN_SOCIAL_AUTH_TOKEN")],
    handle: Annotated[str, typer.Option("--handle")] = "",
    ai_disclosure: Annotated[bool, typer.Option("--ai-disclosure/--no-ai-disclosure")] = False,
    jwt_secret: Annotated[
        str | None, typer.Option("--jwt-secret", envvar="LUMEN_SOCIAL_JWT_SECRET")
    ] = None,
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Encrypt and link a social account (hard-blocks personal YouTube channels with exit 2)."""
    actor = _verify_actor(token, jwt_secret)
    try:
        creds = json.loads(credentials_json)
        if not isinstance(creds, dict):
            raise ValueError("--credentials-json must be a JSON object")
    except Exception as exc:
        _fail(str(exc), code=EXIT_VALIDATION, cause=exc)
    row = _run_with_bus(
        lambda bus, _uow: bus.link_social_account(
            actor,
            channel_id=channel_id,
            platform=platform,
            provider=provider,
            external_account_id=external_account_id,
            display_name=display_name,
            credentials=creds,
            handle=handle,
            ai_disclosure_default=ai_disclosure,
        )
    )
    _emit(
        {
            "id": str(row.id),
            "channel_id": str(row.channel_id),
            "platform": row.platform,
            "external_account_id": row.external_account_id,
            "display_name": row.display_name,
            "status": row.status,
        },
        as_json=as_json,
    )


# ------------------------------------------------------------------
# quota
# ------------------------------------------------------------------


@quota_app.command("check")
def quota_check_cmd(
    oauth_app_key: Annotated[str, typer.Option("--oauth-app-key")],
    bucket_name: Annotated[str, typer.Option("--bucket")],
    cost: Annotated[int, typer.Option("--cost")] = 1,
    debit: Annotated[bool, typer.Option("--debit/--dry-run")] = False,
    token: Annotated[str, typer.Option("--token", envvar="LUMEN_SOCIAL_AUTH_TOKEN")] = "",
    jwt_secret: Annotated[
        str | None, typer.Option("--jwt-secret", envvar="LUMEN_SOCIAL_JWT_SECRET")
    ] = None,
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Check or debit Pacific Time daily API quota (exits 4 when exhausted)."""
    actor = _verify_actor(token, jwt_secret)
    res = _run_with_bus(
        lambda bus, _uow: bus.check_or_debit_pt_quota(
            actor,
            oauth_app_key=oauth_app_key,
            bucket_name=bucket_name,
            cost=cost,
            debit=debit,
        )
    )
    _emit(res.model_dump(mode="json"), as_json=as_json)


@quota_app.command("summary")
def quota_summary_cmd(
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Summarize today's Pacific Time API quota buckets."""
    pt_date = current_pt_date(utcnow())

    async def _query(_bus: SocialCommandBus, uow: UnitOfWork) -> list[QuotaBucketRow]:
        stmt = (
            select(QuotaBucketRow)
            .where(QuotaBucketRow.bucket_date_pt == pt_date)
            .order_by(QuotaBucketRow.oauth_app_key.asc(), QuotaBucketRow.bucket_name.asc())
        )
        return list((await uow.session.execute(stmt)).scalars().all())

    rows = _run_with_bus(_query)
    _emit(
        {
            "bucket_date_pt": pt_date.isoformat(),
            "buckets": [
                {
                    "oauth_app_key": r.oauth_app_key,
                    "bucket_name": r.bucket_name,
                    "used": r.used_count,
                    "limit": r.limit_count,
                    "remaining": max(0, r.limit_count - r.used_count),
                }
                for r in rows
            ],
        },
        as_json=as_json,
    )


# ------------------------------------------------------------------
# analytics
# ------------------------------------------------------------------


@analytics_app.command("snapshot")
def analytics_snapshot_cmd(
    channel_id: Annotated[UUID, typer.Option("--channel-id")],
    platform: Annotated[Platform, typer.Option("--platform")],
    remote_post_id: Annotated[str, typer.Option("--remote-post-id")],
    views: Annotated[int, typer.Option("--views")] = 0,
    likes: Annotated[int, typer.Option("--likes")] = 0,
    revenue_usd: Annotated[str, typer.Option("--revenue-usd")] = "0",
    token: Annotated[str, typer.Option("--token", envvar="LUMEN_SOCIAL_AUTH_TOKEN")] = "",
    jwt_secret: Annotated[
        str | None, typer.Option("--jwt-secret", envvar="LUMEN_SOCIAL_JWT_SECRET")
    ] = None,
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Record an analytics snapshot for a channel."""
    actor = _verify_actor(token, jwt_secret)
    snap = _validate_model(
        AnalyticsSnapshotSpec,
        {
            "platform": platform,
            "remote_post_id": remote_post_id,
            "captured_at": utcnow(),
            "views": views,
            "likes": likes,
            "estimated_revenue_usd": Decimal(revenue_usd),
        },
    )
    row = _run_with_bus(
        lambda bus, _uow: bus.record_analytics_snapshot(actor, channel_id=channel_id, snapshot=snap)
    )
    _emit(
        {
            "id": str(row.id),
            "channel_id": str(row.channel_id),
            "views": row.views,
            "estimated_revenue_usd": str(row.estimated_revenue_usd),
        },
        as_json=as_json,
    )


@analytics_app.command("summary")
def analytics_summary_cmd(
    channel_id: Annotated[UUID, typer.Option("--channel-id")],
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Summarize recorded analytics snapshots for a channel."""

    async def _query(_bus: SocialCommandBus, uow: UnitOfWork) -> dict[str, object]:
        channel = await uow.channels.get(channel_id)
        if channel is None:
            raise LookupError(f"Unknown channel {channel_id}")
        rows = await uow.analytics.list_for_channel(channel_id, limit=500)
        return {
            "channel_id": str(channel_id),
            "slug": channel.slug,
            "lifecycle_state": channel.lifecycle_state,
            "snapshot_count": len(rows),
            "total_views": sum(r.views for r in rows),
            "total_likes": sum(r.likes for r in rows),
            "total_estimated_revenue_usd": str(
                sum((r.estimated_revenue_usd for r in rows), Decimal("0"))
            ),
        }

    payload = _run_with_bus(_query)
    _emit(payload, as_json=as_json)


@analytics_app.command("sunset-candidates")
def analytics_sunset_cmd(
    token: Annotated[str, typer.Option("--token", envvar="LUMEN_SOCIAL_AUTH_TOKEN")],
    jwt_secret: Annotated[
        str | None, typer.Option("--jwt-secret", envvar="LUMEN_SOCIAL_JWT_SECRET")
    ] = None,
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Evaluate all eligible channels against the 90-day / 3-consecutive-loss-month sunset rule."""
    actor = _verify_actor(token, jwt_secret)
    evals = _run_with_bus(lambda bus, _uow: bus.evaluate_sunset_candidates(actor))
    _emit(
        {"evaluations": {str(cid): ev.model_dump(mode="json") for cid, ev in evals.items()}},
        as_json=as_json,
    )


# ------------------------------------------------------------------
# comments
# ------------------------------------------------------------------


@comments_app.command("approve-reply")
def comments_approve_reply_cmd(
    comment_thread_id: Annotated[UUID, typer.Argument(help="CommentThread UUID")],
    reply_text: Annotated[str, typer.Option("--reply-text")],
    token: Annotated[str, typer.Option("--token", envvar="LUMEN_SOCIAL_AUTH_TOKEN")],
    approved: Annotated[bool | None, typer.Option("--approved/--rejected")] = None,
    jwt_secret: Annotated[
        str | None, typer.Option("--jwt-secret", envvar="LUMEN_SOCIAL_JWT_SECRET")
    ] = None,
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Execute the human-only public comment reply gate."""
    if approved is None:
        _fail("Explicit --approved or --rejected flag is required", code=EXIT_VALIDATION)
    actor = _verify_actor(token, jwt_secret, required_human_scope=HumanGateScope.PUBLIC_REPLY)
    cmd = _validate_model(
        ApprovePublicReplyCmd,
        {
            "comment_thread_id": str(comment_thread_id),
            "reply_text": reply_text,
            "approved": approved,
        },
    )
    row = _run_with_bus(lambda bus, _uow: bus.approve_comment_reply(actor, cmd))
    _emit(
        {
            "id": str(row.id),
            "reply_status": row.reply_status,
            "approved_by_actor": row.approved_by_actor,
        },
        as_json=as_json,
    )


# ------------------------------------------------------------------
# plugins
# ------------------------------------------------------------------


@plugins_app.command("list")
def plugins_list_cmd(
    kind: Annotated[PluginKind | None, typer.Option("--kind", help="Filter by plugin kind")] = None,
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """List discovered Lumen Social plugins and manifests."""
    try:
        registry = PluginRegistry.discover()
    except Exception as exc:
        _fail(str(exc), code=_exit_code_for_error(exc), cause=exc)
    manifests = registry.list_by_kind(kind) if kind is not None else registry.list_all()
    if as_json:
        _emit([manifest.model_dump(mode="json") for manifest in manifests], as_json=True)
        return
    if not manifests:
        typer.echo("No plugins discovered.")
        return
    for manifest in manifests:
        typer.echo(f"{manifest.kind.value}:{manifest.plugin_id} ({manifest.version})")


# ------------------------------------------------------------------
# gen-contracts
# ------------------------------------------------------------------


@app.command("gen-contracts")
def gen_contracts_cmd(
    out: Annotated[Path, typer.Option("--out", help="Output directory for schemas")] = Path(
        "contracts"
    ),
    as_json: Annotated[bool, typer.Option("--json/--no-json")] = True,
) -> None:
    """Export REST OpenAPI 3.1 JSON and FastMCP tool schema snapshots."""
    try:
        settings: Settings = load_settings()
    except Exception as exc:
        _fail(str(exc), code=_exit_code_for_error(exc), cause=exc)
    api_app = create_app(settings)
    openapi_schema = api_app.openapi()
    tools_manifest = _run_async(export_mcp_tool_contracts(api_app.state.mcp))

    out.mkdir(parents=True, exist_ok=True)
    (out / "openapi.json").write_text(json.dumps(openapi_schema, indent=2), encoding="utf-8")
    (out / "mcp_tools.json").write_text(
        json.dumps({"tools": tools_manifest}, indent=2), encoding="utf-8"
    )
    _emit(
        {"written": [str(out / "openapi.json"), str(out / "mcp_tools.json")]},
        as_json=as_json,
    )
