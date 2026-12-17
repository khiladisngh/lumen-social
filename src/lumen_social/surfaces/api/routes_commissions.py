from __future__ import annotations

import hashlib
import hmac
import json
from decimal import Decimal, InvalidOperation
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from lumen_social.domain.commands import VerifiedActor
from lumen_social.domain.dailies import DailiesCard, DailiesMediaAsset, PlatformPostPreview
from lumen_social.domain.types import (
    ActorKind,
    LumenURI,
    Platform,
    PostType,
)
from lumen_social.infra.db.models import (
    BibleEntityRow,
    BibleVersionRow,
    ChannelRow,
    CommissionOrderRow,
    SlotRow,
)
from lumen_social.infra.db.repositories import UnitOfWork
from lumen_social.surfaces.api.deps import (
    BusDep,
    SessionmakerDep,
    SettingsDep,
    raise_http_for_error,
)

router = APIRouter(prefix="/api/v1/commissions", tags=["commissions"])

_DEFAULT_POST_TYPE_BY_PLATFORM: dict[Platform, PostType] = {
    Platform.YOUTUBE: PostType.YOUTUBE_SHORT,
    Platform.INSTAGRAM: PostType.INSTAGRAM_REEL,
    Platform.FACEBOOK: PostType.FACEBOOK_REEL,
    Platform.THREADS: PostType.THREADS_TEXT,
}


def verify_hmac_signature(raw_body: bytes, signature: str, secret: str) -> bool:
    """Verify canonical X-Lumen-Signature-256 (`sha256=<hex>`) in constant time."""
    if not secret or not signature.startswith("sha256="):
        return False
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(signature, f"sha256={digest}")


async def _resolve_commission_and_slot(
    session: AsyncSession,
    external_ref: str,
) -> tuple[CommissionOrderRow | None, SlotRow | None]:
    order = (
        await session.execute(
            select(CommissionOrderRow).where(CommissionOrderRow.idempotency_key == external_ref)
        )
    ).scalar_one_or_none()
    if order is not None:
        slot = await session.get(SlotRow, order.slot_id)
        return order, slot

    slot = (
        await session.execute(select(SlotRow).where(SlotRow.slot_key == external_ref).limit(1))
    ).scalar_one_or_none()
    if slot is not None:
        linked_order = (
            await session.get(CommissionOrderRow, slot.active_commission_id)
            if slot.active_commission_id
            else None
        )
        return linked_order, slot

    try:
        parsed_uuid = UUID(external_ref)
    except ValueError:
        return None, None

    order = await session.get(CommissionOrderRow, parsed_uuid)
    if order is not None:
        return order, await session.get(SlotRow, order.slot_id)

    slot = await session.get(SlotRow, parsed_uuid)
    if slot is not None:
        linked_order = (
            await session.get(CommissionOrderRow, slot.active_commission_id)
            if slot.active_commission_id
            else None
        )
        return linked_order, slot

    return None, None


@router.get("/{external_ref}/context")
async def resolve_commission_context(
    external_ref: str,
    sessionmaker: SessionmakerDep,
) -> dict[str, object]:
    """Commission Contract v1 context endpoint matching LumenSocialIntegrationPlugin."""
    async with UnitOfWork(sessionmaker) as uow:
        order, slot = await _resolve_commission_and_slot(uow.session, external_ref)
        if slot is None:
            raise HTTPException(
                status_code=404, detail=f"Unknown commission external_ref {external_ref!r}"
            )
        channel = await uow.channels.get(slot.channel_id)
        if channel is None:
            raise HTTPException(status_code=404, detail=f"Unknown channel {slot.channel_id}")

        entities = list(
            (
                await uow.session.execute(
                    select(BibleEntityRow)
                    .where(BibleEntityRow.channel_id == channel.id)
                    .order_by(BibleEntityRow.entity_kind.asc(), BibleEntityRow.slug.asc())
                )
            )
            .scalars()
            .all()
        )
        bible_refs: list[dict[str, object]] = []
        for ent in entities:
            if ent.active_version_id is None:
                continue
            ver = await uow.session.get(BibleVersionRow, ent.active_version_id)
            if ver is not None:
                bible_refs.append(
                    {
                        "entity_kind": ent.entity_kind,
                        "slug": ent.slug,
                        "display_name": ent.display_name,
                        "version_num": ver.version_num,
                        "uri": ver.uri,
                        "content_sha256": ver.content_sha256,
                        "payload": ver.payload_json,
                    }
                )

        return {
            "external_ref": external_ref,
            "channel": {
                "id": str(channel.id),
                "slug": channel.slug,
                "display_name": channel.display_name,
                "niche": channel.niche,
                "timezone": channel.timezone,
                "lifecycle_state": channel.lifecycle_state,
                "ai_disclosure_default": channel.ai_disclosure_default,
            },
            "slot": {
                "id": str(slot.id),
                "slot_key": slot.slot_key,
                "scheduled_for": slot.scheduled_for.isoformat(),
                "hold_state": slot.hold_state,
                "target_platforms": list(slot.target_platforms),
            },
            "commission_order": (
                {
                    "id": str(order.id),
                    "idempotency_key": order.idempotency_key,
                    "status": order.status,
                    "brief": order.brief_json,
                }
                if order is not None
                else None
            ),
            "bible": bible_refs,
        }


def _build_dailies_card_from_webhook(
    *,
    order: CommissionOrderRow,
    slot: SlotRow,
    channel: ChannelRow,
    payload: dict[str, Any],
) -> tuple[DailiesCard, Decimal]:
    deliverable = payload.get("deliverable")
    if not isinstance(deliverable, dict):
        raise ValueError("order.delivered payload must include a deliverable object")

    title = str(deliverable.get("title", "")).strip()
    caption = str(deliverable.get("caption", ""))
    raw_assets = deliverable.get("assets")
    if not isinstance(raw_assets, list) or not raw_assets:
        raise ValueError("order.delivered deliverable.assets must be a non-empty list")

    digest = str(payload.get("content_digest_sha256", "")).strip()
    if len(digest) != 64:
        digest = hashlib.sha256(
            json.dumps(deliverable, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

    assets: list[DailiesMediaAsset] = []
    for item in raw_assets:
        if not isinstance(item, dict):
            raise ValueError("Each deliverable asset must be a JSON object")
        sha = str(item.get("sha256", "")).strip()
        raw_uri = str(item.get("uri") or f"lumen://cas/sha256/{sha}")
        assets.append(
            DailiesMediaAsset(
                slot_role=str(item.get("slot_role", "")),
                uri=LumenURI.parse(raw_uri),
                sha256=sha,
                mime_type=str(item.get("mime_type") or "application/octet-stream"),
            )
        )

    raw_targets = payload.get("platform_targets")
    targets: list[PlatformPostPreview] = []
    if isinstance(raw_targets, list) and raw_targets:
        for t in raw_targets:
            if not isinstance(t, dict):
                raise ValueError("Each platform_targets item must be a JSON object")
            targets.append(PlatformPostPreview.model_validate(t))
    else:
        slot_platforms = [Platform(p) for p in (slot.target_platforms or [Platform.YOUTUBE.value])]
        for plat in slot_platforms:
            post_type = _DEFAULT_POST_TYPE_BY_PLATFORM[plat]
            targets.append(
                PlatformPostPreview(
                    platform=plat,
                    post_type=post_type,
                    title=title if plat in (Platform.YOUTUBE, Platform.FACEBOOK) else "",
                    text=caption or title,
                    ai_disclosure=channel.ai_disclosure_default,
                )
            )

    raw_ver = payload.get("deliverable_version")
    if raw_ver is not None:
        version_num = int(raw_ver)
    elif order.deliverable_digest_sha256 == digest and order.deliverable_version is not None:
        version_num = order.deliverable_version
    else:
        version_num = (order.deliverable_version or 0) + 1

    cost_receipt = payload.get("cost_receipt")
    cost_usd = Decimal("0")
    if isinstance(cost_receipt, dict) and "total_usd" in cost_receipt:
        try:
            cost_usd = Decimal(str(cost_receipt["total_usd"]))
        except InvalidOperation as exc:
            raise ValueError("Invalid cost_receipt.total_usd value") from exc

    card = DailiesCard(
        slot_id=slot.id,
        channel_slug=channel.slug,
        commission_order_id=order.id,
        deliverable_version=version_num,
        deliverable_digest_sha256=digest,
        episode_title=title,
        episode_caption=caption,
        scheduled_for=slot.scheduled_for,
        assets=tuple(assets),
        platform_targets=tuple(targets),
    )
    return card, cost_usd


@router.post("/webhooks")
async def receive_commission_webhook(
    request: Request,
    bus: BusDep,
    sessionmaker: SessionmakerDep,
    settings: SettingsDep,
    x_lumen_signature_256: Annotated[str | None, Header(alias="X-Lumen-Signature-256")] = None,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
    x_lumen_event: Annotated[str | None, Header(alias="X-Lumen-Event")] = None,
) -> dict[str, object]:
    """Receive HMAC-SHA256 signed Commission Contract v1 webhooks from Lumen Studio."""
    if not x_lumen_signature_256 or not x_lumen_signature_256.strip():
        raise HTTPException(status_code=401, detail="Missing X-Lumen-Signature-256 header")

    raw_body = await request.body()
    secret = settings.webhook_secret.get_secret_value()
    if not verify_hmac_signature(raw_body, x_lumen_signature_256.strip(), secret):
        raise HTTPException(status_code=403, detail="Invalid X-Lumen-Signature-256 signature")

    if not idempotency_key or not idempotency_key.strip():
        raise HTTPException(status_code=422, detail="Missing Idempotency-Key header")
    if not x_lumen_event or not x_lumen_event.strip():
        raise HTTPException(status_code=422, detail="Missing X-Lumen-Event header")

    try:
        envelope = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=422, detail="Invalid JSON webhook body") from exc
    if not isinstance(envelope, dict):
        raise HTTPException(status_code=422, detail="Webhook body must be a JSON object")

    event_type = x_lumen_event.strip()
    idem_key = idempotency_key.strip()
    if "event_type" in envelope and str(envelope["event_type"]) != event_type:
        raise HTTPException(
            status_code=422, detail="Header X-Lumen-Event mismatches body event_type"
        )
    if "idempotency_key" in envelope and str(envelope["idempotency_key"]) != idem_key:
        raise HTTPException(
            status_code=422, detail="Header Idempotency-Key mismatches body idempotency_key"
        )

    payload = envelope.get("payload") if isinstance(envelope.get("payload"), dict) else envelope
    if event_type != "order.delivered":
        return {
            "status": "accepted",
            "event_type": event_type,
            "idempotency_key": idem_key,
        }

    external_ref = str(payload.get("external_ref", "")).strip()
    if not external_ref:
        raise HTTPException(status_code=422, detail="order.delivered payload requires external_ref")

    async with UnitOfWork(sessionmaker) as uow:
        order, slot = await _resolve_commission_and_slot(uow.session, external_ref)
        if order is None or slot is None:
            raise HTTPException(
                status_code=404,
                detail=f"No active commission order found for external_ref {external_ref!r}",
            )
        channel = await uow.channels.get(order.channel_id)
        if channel is None:
            raise HTTPException(status_code=404, detail=f"Unknown channel {order.channel_id}")

    integration_actor = VerifiedActor(
        actor_id="lumen-studio-webhook",
        actor_kind=ActorKind.INTEGRATION,
        scopes=frozenset({"commissions:deliver"}),
    )
    try:
        card, cost_usd = _build_dailies_card_from_webhook(
            order=order,
            slot=slot,
            channel=channel,
            payload=payload,
        )
        review = await bus.receive_commission_delivery(
            integration_actor,
            commission_order_id=order.id,
            card=card,
            cost_usd=cost_usd,
            correlation_id=idem_key,
        )
    except Exception as exc:
        raise_http_for_error(exc)

    return {
        "status": "accepted",
        "event_type": event_type,
        "idempotency_key": idem_key,
        "commission_order_id": str(order.id),
        "dailies_review_id": str(review.id),
        "deliverable_version": review.deliverable_version,
        "deliverable_digest_sha256": review.deliverable_digest_sha256,
    }
