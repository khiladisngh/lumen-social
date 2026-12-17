from __future__ import annotations

import ast
import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, cast
from uuid import UUID, uuid4

import httpx
import pytest
from lumen_provider_studio import (
    DEFAULT_STUDIO_URL,
    ORDER_COSTS_PATH,
    ORDER_REWORK_PATH,
    ORDER_STATUS_PATH,
    ORDERS_PATH,
    STUDIOS_PATH,
    LumenStudioClientPlugin,
)
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from lumen_social.app.bus import SocialCommandBus
from lumen_social.domain.commands import (
    ApproveChannelLaunchCmd,
    CommissionSlotCmd,
    CreateBibleVersionCmd,
    CreateChannelCmd,
    CreateSlotCmd,
    VerifiedActor,
)
from lumen_social.domain.dailies import DailiesCard, DailiesMediaAsset, PlatformPostPreview
from lumen_social.domain.types import (
    ActorKind,
    CommissionOrderStatus,
    DailiesDecision,
    GateRejectedError,
    HumanGateScope,
    LumenURI,
    Platform,
    PostType,
    PublisherBackend,
    SlotHoldState,
)
from lumen_social.infra.db.models import CommissionOrderRow, DailiesReviewRow, SlotRow
from lumen_social.sdk import (
    PluginError,
    PluginKind,
    PluginRegistry,
    assert_studio_provider_plugin_conforms,
    canonical_json,
    sign_webhook_payload,
)

SIGNING_SECRET = "studio-provider-webhook-signing-secret-min-32-chars!"
AUTH_TOKEN = "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.studio-service-token"
EXPLICIT_TIMEOUT = {"connect": 15.0, "read": 15.0, "write": 15.0, "pool": 15.0}


@pytest.fixture(autouse=True)
def _isolated_studio_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LUMEN_STUDIO_URL", raising=False)
    monkeypatch.delenv("LUMEN_STUDIO_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("LUMEN_STUDIO_WEBHOOK_SECRET", raising=False)


def _mock_studio(
    requests: list[httpx.Request],
    respond: Callable[[httpx.Request], httpx.Response],
) -> httpx.MockTransport:
    def _handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return respond(request)

    return httpx.MockTransport(_handle)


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
        scopes=frozenset({"channels:write", "slots:write", "commissions:write"}),
    )


def test_lumen_studio_plugin_conforms_discovers_protects_secrets_and_is_pure() -> None:
    plugin = LumenStudioClientPlugin(
        auth_token=AUTH_TOKEN,
        signing_secret=SIGNING_SECRET,
    )
    manifest = assert_studio_provider_plugin_conforms(plugin)
    assert manifest.plugin_id == "lumen-studio"
    assert manifest.kind == PluginKind.STUDIO_PROVIDER
    assert manifest.sidecar is not None
    assert manifest.sidecar.endpoint == DEFAULT_STUDIO_URL
    assert manifest.sidecar.hmac_header == "X-Lumen-Signature-256"

    # Secrets must NEVER appear in manifest serialization or repr().
    rendered = manifest.model_dump_json() + repr(plugin)
    assert AUTH_TOKEN not in rendered
    assert SIGNING_SECRET not in rendered

    # Discoverable via entry points group "lumen_social.plugins".
    registry = PluginRegistry.discover()
    discovered = registry.get(PluginKind.STUDIO_PROVIDER, "lumen-studio")
    assert isinstance(discovered, LumenStudioClientPlugin)
    assert "lumen-studio" in [
        m.plugin_id for m in registry.list_by_kind(PluginKind.STUDIO_PROVIDER)
    ]

    # Boundary AST guard: plugin imports ONLY lumen_social.{domain,sdk}, stdlib, pydantic, httpx.
    plugin_src = (
        Path(__file__).resolve().parents[2]
        / "plugins"
        / "provider-lumen-studio"
        / "src"
        / "lumen_provider_studio"
    )
    forbidden = {
        "boto3",
        "botocore",
        "fastapi",
        "fastmcp",
        "lumen_social.app",
        "lumen_social.infra",
        "lumen_social.surfaces",
        "lumen_studio",
        "psycopg",
        "sqlalchemy",
        "structlog",
        "typer",
    }
    py_files = sorted(plugin_src.glob("*.py"))
    assert len(py_files) >= 2
    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    root = alias.name.split(".")[0]
                    assert root not in forbidden, f"Forbidden import {alias.name} in {py_file}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                for bad in forbidden:
                    assert node.module != bad and not node.module.startswith(f"{bad}."), (
                        f"Forbidden import-from {node.module} in {py_file}"
                    )


@pytest.mark.parametrize(
    "bad_url",
    [
        "ftp://lumen-studio:8796/api",
        "javascript:alert(1)",
        "http://user:pass@lumen-studio:8796",
        "https://studio.example/api#frag",
        "https://studio.example:99999/api",
        " https://studio.example/api",
    ],
)
def test_unsafe_studio_and_webhook_urls_and_short_secrets_fail_closed(bad_url: str) -> None:
    with pytest.raises(PluginError):
        LumenStudioClientPlugin(studio_url=bad_url)
    with pytest.raises(PluginError):
        LumenStudioClientPlugin(webhook_url=bad_url)
    with pytest.raises(PluginError, match="https"):
        LumenStudioClientPlugin(webhook_url="http://attacker.example/hook")
    with pytest.raises(PluginError, match="at least 32"):
        LumenStudioClientPlugin(signing_secret="too-short")


@pytest.mark.asyncio
async def test_track1_rest_routes_studios_orders_status_costs_and_rework_roundtrip() -> None:
    order_id = str(uuid4())
    rewound_task_id = str(uuid4())
    requests: list[httpx.Request] = []

    def _respond(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == STUDIOS_PATH:
            return httpx.Response(
                200,
                json=[
                    {
                        "id": str(uuid4()),
                        "slug": "faceless-explainer",
                        "display_name": "Faceless Explainer Studio",
                        "engine_plugin": "faceless-explainer",
                        "studio_role": "turnkey",
                        "active_revision_id": str(uuid4()),
                        "status": "active",
                    }
                ],
            )
        if req.method == "POST" and req.url.path == ORDERS_PATH:
            body = json.loads(req.content)
            return httpx.Response(
                201,
                json={
                    "id": order_id,
                    "idempotency_key": body["idempotency_key"],
                    "client_id": body["client_id"],
                    "external_ref": body["external_ref"],
                    "priority": body["priority"],
                    "status": "running",
                    "active_deliverable_id": None,
                    "spend_approved_by_actor": None,
                },
            )
        if req.method == "GET" and req.url.path == ORDER_STATUS_PATH.format(order_id=order_id):
            return httpx.Response(
                200,
                json={
                    "id": order_id,
                    "idempotency_key": "comm-slot-01",
                    "client_id": "lumen-social",
                    "external_ref": "slot:2026-12-20.01",
                    "priority": 1,
                    "status": "running",
                    "active_deliverable_id": None,
                    "spend_approved_by_actor": None,
                },
            )
        if req.method == "GET" and req.url.path == ORDER_COSTS_PATH.format(order_id=order_id):
            return httpx.Response(
                200,
                json={
                    "order_id": order_id,
                    "total_usd": "0.012000",
                    "total_credits": 0,
                    "entries": [
                        {
                            "role_name": "research",
                            "cost_usd": "0.012000",
                            "status": "settled",
                        }
                    ],
                },
            )
        if req.method == "POST" and req.url.path == ORDER_REWORK_PATH.format(order_id=order_id):
            return httpx.Response(
                200,
                json={"order_id": order_id, "rewound_task_ids": [rewound_task_id]},
            )
        return httpx.Response(404, json={"detail": f"Unhandled {req.method} {req.url.path}"})

    plugin = LumenStudioClientPlugin(
        auth_token=AUTH_TOKEN,
        signing_secret=SIGNING_SECRET,
        webhook_url="https://social.example/api/v1/commissions/webhooks",
        transport=_mock_studio(requests, _respond),
    )

    studios = await plugin.list_studios()
    assert len(studios) == 1
    assert studios[0]["slug"] == "faceless-explainer"
    assert requests[0].headers["Authorization"] == f"Bearer {AUTH_TOKEN}"
    assert requests[0].extensions["timeout"] == EXPLICIT_TIMEOUT

    submitted = await plugin.submit_commission(
        "slot:2026-12-20.01",
        {
            "title": "Why Battery Costs Fell 80%",
            "caption": "Primary-source breakdown",
            "priority": 1,
            "requires_paid_spend": False,
            "max_usd": "0.00",
            "steps": [
                {
                    "step_key": "render",
                    "studio_slug": "faceless-explainer",
                    "required_capabilities": ["cpu"],
                    "slot_cost": {"cpu": 1},
                }
            ],
        },
        idempotency_key="comm-slot-01",
    )
    assert submitted["studio_order_id"] == order_id
    assert submitted["status"] == "running"
    order_req = requests[1]
    assert order_req.headers["Idempotency-Key"] == "comm-slot-01"
    sent_order = json.loads(order_req.content)
    assert sent_order["client_id"] == "lumen-social"
    assert sent_order["external_ref"] == "slot:2026-12-20.01"
    assert sent_order["requires_paid_spend"] is False
    assert sent_order["webhook_url"] == "https://social.example/api/v1/commissions/webhooks"
    assert sent_order["steps"][0]["studio_slug"] == "faceless-explainer"

    status_resp = await plugin.get_order_status(order_id)
    assert status_resp["id"] == order_id
    assert status_resp["status"] == "running"

    costs_resp = await plugin.get_order_costs(order_id)
    assert costs_resp["total_usd"] == "0.012000"
    assert len(cast(list[Any], costs_resp["entries"])) == 1

    rework_resp = await plugin.request_rework(
        order_id,
        "Tighten intro pacing by 1.5s",
        notes={"target_step_key": "render"},
        idempotency_key="rework-slot-01-v2",
    )
    assert rework_resp == {"order_id": order_id, "rewound_task_ids": [rewound_task_id]}
    rework_req = requests[4]
    assert rework_req.headers["Idempotency-Key"] == "rework-slot-01-v2"
    assert json.loads(rework_req.content) == {
        "idempotency_key": "rework-slot-01-v2",
        "note": "Tighten intro pacing by 1.5s",
        "target_step_key": "render",
    }

    # Guardrail failure cases fail closed before hitting network.
    before_count = len(requests)
    with pytest.raises(TypeError, match="strict bool"):
        await plugin.submit_commission(
            "slot:2026-12-20.02",
            {"studio_slug": "faceless-explainer", "requires_paid_spend": "false"},
            idempotency_key="comm-bad-bool",
        )
    with pytest.raises(GateRejectedError):
        await plugin.submit_commission(
            "slot:2026-12-20.02",
            {"studio_slug": "faceless-explainer", "title": "Made with AI battery recap"},
            idempotency_key="comm-ai-attr",
        )
    with pytest.raises(PluginError, match="external_ref"):
        await plugin.submit_commission(
            "../etc/passwd",
            {"studio_slug": "faceless-explainer"},
            idempotency_key="comm-bad-ref",
        )
    with pytest.raises(PluginError, match="UUID"):
        await plugin.get_order_status("../admin")
    with pytest.raises(PluginError, match="UUID"):
        await plugin.get_order_costs("not-a-uuid")
    assert len(requests) == before_count

    # Upstream 503 raises HTTPStatusError cleanly.
    down_plugin = LumenStudioClientPlugin(
        transport=_mock_studio(
            requests, lambda _r: httpx.Response(503, json={"detail": "studio unavailable"})
        )
    )
    with pytest.raises(httpx.HTTPStatusError):
        await down_plugin.list_studios()


def test_canonical_json_hmac_verification_parity_and_tamper_rejection() -> None:
    plugin = LumenStudioClientPlugin(signing_secret=SIGNING_SECRET)

    # Exact canonical JSON envelope produced by Track 1 LumenSocialIntegrationPlugin.
    envelope: dict[str, object] = {
        "event_type": "order.delivered",
        "idempotency_key": "order.delivered:slot-1:" + ("c" * 64),
        "payload": {
            "external_ref": "slot-1",
            "content_digest_sha256": "c" * 64,
            "deliverable": {
                "title": "Why Rates Moved",
                "caption": "Primary-source breakdown",
                "assets": [
                    {
                        "slot_role": "video_9x16",
                        "asset_version_id": str(uuid4()),
                        "sha256": "c" * 64,
                    }
                ],
            },
            "cost_receipt": {"total_usd": "0.012000", "entries": []},
        },
    }
    raw_body = canonical_json(envelope)
    sig = sign_webhook_payload(raw_body, SIGNING_SECRET)

    assert plugin.verify_signature(raw_body, sig, SIGNING_SECRET) is True
    parsed = plugin.parse_and_verify_webhook(raw_body, signature=sig)
    assert parsed["event_type"] == "order.delivered"

    # Tampered body, flipped signature, wrong secret, and missing secret MUST fail closed.
    tampered_body = raw_body.replace(b"0.012000", b"9.999999")
    tampered_sig = sig[:-1] + ("1" if sig[-1] == "0" else "0")
    assert plugin.verify_signature(tampered_body, sig, SIGNING_SECRET) is False
    assert plugin.verify_signature(raw_body, tampered_sig, SIGNING_SECRET) is False
    assert plugin.verify_signature(raw_body, sig, "wrong-" + SIGNING_SECRET) is False
    assert plugin.verify_signature(raw_body, "", SIGNING_SECRET) is False
    assert plugin.verify_signature(raw_body, sig, "") is False

    with pytest.raises(PluginError, match="Invalid X-Lumen-Signature-256"):
        plugin.parse_and_verify_webhook(tampered_body, signature=sig)

    unsigned = LumenStudioClientPlugin()
    with pytest.raises(PluginError, match="not configured"):
        unsigned.parse_and_verify_webhook(raw_body, signature=sig)


@pytest.mark.asyncio
async def test_pg19_commission_flow_submit_deliver_rework_and_costs(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
) -> None:
    _engine, sessionmaker = pg_db
    bus = SocialCommandBus(sessionmaker)
    human = _human_actor()
    agent = _agent_actor()

    studio_order_uuid = uuid4()
    rewound_task_uuid = uuid4()
    requests: list[httpx.Request] = []

    def _studio_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST" and req.url.path == ORDERS_PATH:
            payload = json.loads(req.content)
            return httpx.Response(
                201,
                json={
                    "id": str(studio_order_uuid),
                    "idempotency_key": payload["idempotency_key"],
                    "client_id": payload["client_id"],
                    "external_ref": payload["external_ref"],
                    "priority": payload["priority"],
                    "status": "running",
                    "active_deliverable_id": None,
                    "spend_approved_by_actor": None,
                },
            )
        if req.method == "POST" and req.url.path == ORDER_REWORK_PATH.format(
            order_id=str(studio_order_uuid)
        ):
            return httpx.Response(
                200,
                json={
                    "order_id": str(studio_order_uuid),
                    "rewound_task_ids": [str(rewound_task_uuid)],
                },
            )
        if req.method == "GET" and req.url.path == ORDER_COSTS_PATH.format(
            order_id=str(studio_order_uuid)
        ):
            return httpx.Response(
                200,
                json={
                    "order_id": str(studio_order_uuid),
                    "total_usd": "0.015000",
                    "total_credits": 0,
                    "entries": [{"role_name": "script", "cost_usd": "0.015000"}],
                },
            )
        return httpx.Response(404, json={"detail": "not found"})

    plugin = LumenStudioClientPlugin(
        auth_token=AUTH_TOKEN,
        signing_secret=SIGNING_SECRET,
        transport=_mock_studio(requests, _studio_handler),
    )

    scheduled_for = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    channel = await bus.create_channel(
        agent,
        CreateChannelCmd(
            slug="pointstat-studio",
            display_name="Pointstat Studio",
            publisher_backend=PublisherBackend.DIRECT,
        ),
    )
    await bus.approve_launch(human, ApproveChannelLaunchCmd(channel_id=channel.id, approved=True))
    _entity, bible_v1 = await bus.pin_bible_entity(
        human,
        CreateBibleVersionCmd(
            channel_id=channel.id,
            entity_kind="brand",
            slug="tokens",
            display_name="Brand Tokens",
            content_sha256="d" * 64,
            payload={"palette": "slate"},
        ),
    )
    slot = await bus.open_slot(
        agent,
        CreateSlotCmd(
            channel_id=channel.id,
            slot_key="slot-studio-01",
            scheduled_for=scheduled_for,
            target_platforms=[Platform.YOUTUBE],
        ),
    )
    comm_order = await bus.commission_slot(
        agent,
        CommissionSlotCmd(
            slot_id=slot.id,
            idempotency_key="comm-studio-01",
            brief={
                "studio_slug": "faceless-explainer",
                "bible_uri": bible_v1.uri,
                "topic": "Global Solar Adoption",
            },
        ),
    )

    # 1. Submit commission to Track 1 Lumen Studio & link studio_order_id in PG19.
    studio_receipt = await plugin.submit_commission(
        comm_order.idempotency_key,
        comm_order.brief_json,
        idempotency_key=comm_order.idempotency_key,
    )
    assert studio_receipt["studio_order_id"] == str(studio_order_uuid)

    async with sessionmaker() as session, session.begin():
        order_row = await session.get(CommissionOrderRow, comm_order.id)
        assert order_row is not None
        order_row.studio_order_id = UUID(str(studio_receipt["studio_order_id"]))

    # 2. Verify signed order.delivered webhook from Track 1 and ingest into PG19 Dailies.
    digest = "e" * 64
    webhook_envelope: dict[str, object] = {
        "event_type": "order.delivered",
        "idempotency_key": f"order.delivered:{comm_order.idempotency_key}:{digest}",
        "payload": {
            "external_ref": comm_order.idempotency_key,
            "content_digest_sha256": digest,
            "deliverable": {
                "title": "Global Solar Adoption 2010-2026",
                "caption": "Installed capacity multiplied over 25x.",
                "assets": [
                    {
                        "slot_role": "video_9x16",
                        "uri": f"lumen://cas/sha256/{digest}",
                        "sha256": digest,
                        "mime_type": "video/mp4",
                    }
                ],
            },
            "cost_receipt": {"total_usd": "0.015000", "entries": []},
        },
    }
    raw_webhook = canonical_json(webhook_envelope)
    sig = sign_webhook_payload(raw_webhook, SIGNING_SECRET)
    verified_env = plugin.parse_and_verify_webhook(raw_webhook, signature=sig)
    wh_payload = cast(dict[str, Any], verified_env["payload"])
    deliv = cast(dict[str, Any], wh_payload["deliverable"])

    card = DailiesCard(
        slot_id=slot.id,
        channel_slug=channel.slug,
        commission_order_id=comm_order.id,
        deliverable_version=1,
        deliverable_digest_sha256=digest,
        episode_title=str(deliv["title"]),
        episode_caption=str(deliv["caption"]),
        scheduled_for=slot.scheduled_for,
        assets=(
            DailiesMediaAsset(
                slot_role="video_9x16",
                uri=LumenURI.parse(f"lumen://cas/sha256/{digest}"),
                sha256=digest,
                mime_type="video/mp4",
            ),
        ),
        platform_targets=(
            PlatformPostPreview(
                platform=Platform.YOUTUBE,
                post_type=PostType.YOUTUBE_SHORT,
                title=str(deliv["title"]),
                text=str(deliv["caption"]),
            ),
        ),
    )
    review = await bus.receive_commission_delivery(
        agent,
        commission_order_id=comm_order.id,
        card=card,
        cost_usd=Decimal(str(wh_payload["cost_receipt"]["total_usd"])),
    )
    assert review.decision == DailiesDecision.PENDING.value
    assert review.deliverable_version == 1

    # 3. Request Dailies changes -> holds slot REWORKING + dispatches Track 1 rework + reads costs.
    updated_rev, updated_slot = await bus.request_dailies_changes(
        human,
        dailies_review_id=review.id,
        note="Tighten opening visual hook",
    )
    assert updated_rev.decision == DailiesDecision.CHANGES_REQUESTED.value
    assert updated_slot.hold_state == SlotHoldState.REWORKING.value
    assert updated_slot.scheduled_for == scheduled_for

    rework = await plugin.request_rework(
        str(studio_order_uuid),
        updated_rev.reviewer_note,
        notes={"target_step_key": "produce"},
        idempotency_key=f"rework:{comm_order.id}:v2",
    )
    assert rework["rewound_task_ids"] == [str(rewound_task_uuid)]

    costs = await plugin.get_order_costs(str(studio_order_uuid))
    assert costs["total_usd"] == "0.015000"

    # Confirm PG19 state stays shielded against T-6h sweeper and retains cost & studio_order_id.
    await bus.run_t6h_sweeper(agent, now=scheduled_for - timedelta(hours=2))
    async with sessionmaker() as session:
        stored_order = await session.get(CommissionOrderRow, comm_order.id)
        stored_slot = await session.get(SlotRow, slot.id)
        stored_review = await session.get(DailiesReviewRow, review.id)
        assert stored_order is not None
        assert stored_order.studio_order_id == studio_order_uuid
        assert stored_order.status == CommissionOrderStatus.REWORK_REQUESTED.value
        assert stored_order.cost_usd == Decimal("0.015000")
        assert stored_slot is not None
        assert stored_slot.hold_state == SlotHoldState.REWORKING.value
        assert stored_review is not None
        assert stored_review.decision == DailiesDecision.CHANGES_REQUESTED.value
