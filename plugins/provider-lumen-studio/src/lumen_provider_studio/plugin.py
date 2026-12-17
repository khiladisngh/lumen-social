from __future__ import annotations

import json
import os
import re
from collections.abc import Mapping
from decimal import Decimal, InvalidOperation
from urllib.parse import quote
from uuid import UUID

import httpx
from pydantic import SecretStr

from lumen_social.domain.types import assert_clean_public_text, require_strict_bool
from lumen_social.sdk import (
    PluginError,
    PluginKind,
    PluginManifest,
    SidecarSpec,
    SidecarTransport,
    canonical_json,
    validate_safe_url,
    validate_safe_webhook_url,
    verify_webhook_signature,
)

PLUGIN_ID = "lumen-studio"
PLUGIN_VERSION = "0.1.0"
DEFAULT_STUDIO_URL = "http://lumen-studio:8796"
DEFAULT_CLIENT_ID = "lumen-social"
STUDIO_URL_ENV = "LUMEN_STUDIO_URL"
STUDIO_AUTH_ENV = "LUMEN_STUDIO_AUTH_TOKEN"
SIGNING_KEY_ENV = "LUMEN_STUDIO_WEBHOOK_SECRET"
MIN_SIGNING_KEY_LENGTH = 32

STUDIOS_PATH = "/api/v1/studios"
ORDERS_PATH = "/api/v1/orders"
ORDER_STATUS_PATH = "/api/v1/orders/{order_id}"
ORDER_COSTS_PATH = "/api/v1/orders/{order_id}/costs"
ORDER_REWORK_PATH = "/api/v1/orders/{order_id}/rework"

_EXTERNAL_REF_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,199}")
_IDEMPOTENCY_KEY_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,511}")
_STEP_KEY_RE = re.compile(r"[a-z0-9][a-z0-9_-]{0,127}")


def _require_match(value: str, pattern: re.Pattern[str], *, field: str) -> str:
    if pattern.fullmatch(value) is None:
        raise PluginError(f"Invalid {field}: {value!r}")
    return value


def _validate_order_id(studio_order_id: str) -> str:
    cleaned = studio_order_id.strip()
    if not cleaned or cleaned != studio_order_id:
        raise PluginError(f"Invalid studio_order_id: {studio_order_id!r}")
    try:
        parsed = UUID(cleaned)
    except ValueError as exc:
        raise PluginError(f"studio_order_id must be a valid UUID, got {studio_order_id!r}") from exc
    return str(parsed)


def _normalize_steps(brief: Mapping[str, object]) -> list[dict[str, object]]:
    raw_steps = brief.get("steps")
    if raw_steps is not None:
        if not isinstance(raw_steps, list) or len(raw_steps) == 0:
            raise PluginError("Commission brief 'steps' must be a non-empty list")
        normalized: list[dict[str, object]] = []
        for idx, item in enumerate(raw_steps):
            if not isinstance(item, Mapping):
                raise PluginError(f"Commission brief steps[{idx}] must be an object")
            step_key = _require_match(
                str(item.get("step_key", "")),
                _STEP_KEY_RE,
                field=f"steps[{idx}].step_key",
            )
            studio_slug = _require_match(
                str(item.get("studio_slug", "")),
                _STEP_KEY_RE,
                field=f"steps[{idx}].studio_slug",
            )
            raw_deps = item.get("depends_on")
            raw_caps = item.get("required_capabilities")
            raw_slot_cost = item.get("slot_cost")
            step_obj: dict[str, object] = {
                "step_key": step_key,
                "studio_slug": studio_slug,
                "depends_on": [str(dep) for dep in raw_deps] if isinstance(raw_deps, list) else [],
                "required_capabilities": (
                    [str(cap) for cap in raw_caps] if isinstance(raw_caps, list) else []
                ),
                "slot_cost": dict(raw_slot_cost) if isinstance(raw_slot_cost, Mapping) else {},
            }
            if item.get("studio_rev_num") is not None:
                rev = item["studio_rev_num"]
                if isinstance(rev, bool) or not isinstance(rev, int) or rev < 1:
                    raise PluginError(f"steps[{idx}].studio_rev_num must be an integer >= 1")
                step_obj["studio_rev_num"] = rev
            normalized.append(step_obj)
        return normalized

    studio_slug_raw = brief.get("studio_slug")
    if isinstance(studio_slug_raw, str) and studio_slug_raw.strip():
        studio_slug = _require_match(studio_slug_raw.strip(), _STEP_KEY_RE, field="studio_slug")
        step_key = _require_match(
            str(brief.get("step_key", "produce")),
            _STEP_KEY_RE,
            field="step_key",
        )
        raw_brief_caps = brief.get("required_capabilities")
        raw_brief_cost = brief.get("slot_cost")
        single: dict[str, object] = {
            "step_key": step_key,
            "studio_slug": studio_slug,
            "depends_on": [],
            "required_capabilities": (
                [str(cap) for cap in raw_brief_caps] if isinstance(raw_brief_caps, list) else []
            ),
            "slot_cost": dict(raw_brief_cost) if isinstance(raw_brief_cost, Mapping) else {},
        }
        if brief.get("studio_rev_num") is not None:
            rev = brief["studio_rev_num"]
            if isinstance(rev, bool) or not isinstance(rev, int) or rev < 1:
                raise PluginError("studio_rev_num must be an integer >= 1")
            single["studio_rev_num"] = rev
        return [single]

    raise PluginError("Commission brief must provide non-empty 'steps' or 'studio_slug'")


def _normalize_max_usd(raw: object) -> str:
    if raw is None:
        return "0"
    if isinstance(raw, bool):
        raise PluginError("max_usd must be a non-negative decimal, not bool")
    try:
        dec = Decimal(str(raw))
    except InvalidOperation as exc:
        raise PluginError(f"Invalid max_usd value: {raw!r}") from exc
    if not dec.is_finite() or dec < Decimal("0"):
        raise PluginError(f"max_usd must be a finite non-negative decimal, got {raw!r}")
    return str(dec)


class LumenStudioClientPlugin:
    """StudioProviderPlugin communicating with Lumen Studio via Commission Contract v1 REST."""

    def __init__(
        self,
        *,
        studio_url: str | None = None,
        auth_token: str | None = None,
        signing_secret: str | None = None,
        webhook_url: str | None = None,
        client_id: str = DEFAULT_CLIENT_ID,
        timeout_seconds: float = 15.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        endpoint = studio_url or os.environ.get(STUDIO_URL_ENV) or DEFAULT_STUDIO_URL
        try:
            validate_safe_url(endpoint, allow_http=True)
        except ValueError as exc:
            raise PluginError(str(exc)) from exc
        self._base_url = endpoint.rstrip("/")

        if webhook_url is not None:
            try:
                validate_safe_webhook_url(webhook_url, sidecar_url=self._base_url)
            except ValueError as exc:
                raise PluginError(str(exc)) from exc
        self._webhook_url = webhook_url

        raw_token = auth_token if auth_token is not None else os.environ.get(STUDIO_AUTH_ENV)
        cleaned_token = (
            raw_token.strip() if isinstance(raw_token, str) and raw_token.strip() else None
        )
        self._auth_token: SecretStr | None = SecretStr(cleaned_token) if cleaned_token else None

        raw_secret = (
            signing_secret if signing_secret is not None else os.environ.get(SIGNING_KEY_ENV)
        )
        if raw_secret is not None and raw_secret != "":
            if len(raw_secret) < MIN_SIGNING_KEY_LENGTH:
                raise PluginError(
                    f"Webhook signing secret must be at least {MIN_SIGNING_KEY_LENGTH} characters"
                )
            self._signing_secret: SecretStr | None = SecretStr(raw_secret)
        else:
            self._signing_secret = None

        cleaned_client = client_id.strip()
        if not cleaned_client:
            raise PluginError("client_id must be non-empty")
        self._client_id = cleaned_client

        self._sidecar = SidecarSpec(
            transport=SidecarTransport.HTTP_OPENAPI,
            endpoint=self._base_url,
            timeout_seconds=timeout_seconds,
        )
        self._manifest = PluginManifest(
            plugin_id=PLUGIN_ID,
            kind=PluginKind.STUDIO_PROVIDER,
            version=PLUGIN_VERSION,
            display_name="Lumen Studio",
            description=(
                "Submits production commissions to Lumen Studio, tracks order status/costs/rework, "
                "and verifies signed delivery webhooks."
            ),
            sidecar=self._sidecar,
        )
        self._timeout = httpx.Timeout(timeout_seconds)
        self._transport = transport

    def __repr__(self) -> str:
        return (
            f"LumenStudioClientPlugin(endpoint={self._base_url!r}, "
            f"client_id={self._client_id!r}, "
            f"has_auth_token={self._auth_token is not None}, "
            f"has_signing_secret={self._signing_secret is not None})"
        )

    @property
    def manifest(self) -> PluginManifest:
        return self._manifest

    async def list_studios(self) -> list[dict[str, object]]:
        """Fetch registered production Studios from `GET /api/v1/studios`."""
        response = await self._send("GET", f"{self._base_url}{STUDIOS_PATH}")
        body = self._parse_json(response, context="Lumen Studio studios list")
        if not isinstance(body, list) or not all(isinstance(item, dict) for item in body):
            raise PluginError("Lumen Studio studios response must be a JSON array of objects")
        return body

    async def submit_commission(
        self,
        external_ref: str,
        brief: Mapping[str, object],
        *,
        idempotency_key: str,
    ) -> dict[str, object]:
        """Submit a production commission to `POST /api/v1/orders` with strict idempotency."""
        ref = _require_match(external_ref, _EXTERNAL_REF_RE, field="external_ref")
        idem = _require_match(idempotency_key, _IDEMPOTENCY_KEY_RE, field="idempotency_key")

        for copy_field in ("title", "caption"):
            raw_copy = brief.get(copy_field)
            if isinstance(raw_copy, str) and raw_copy:
                assert_clean_public_text(raw_copy, field=copy_field)

        requires_paid_spend = require_strict_bool(
            brief.get("requires_paid_spend", False),
            field="requires_paid_spend",
        )
        steps = _normalize_steps(brief)

        raw_priority = brief.get("priority", 2)
        if (
            isinstance(raw_priority, bool)
            or not isinstance(raw_priority, int)
            or not (0 <= raw_priority <= 3)
        ):
            raise PluginError(f"Order priority must be an integer 0..3, got {raw_priority!r}")

        raw_inputs = brief.get("client_inputs")
        if raw_inputs is None:
            client_inputs = ["brief"]
        elif isinstance(raw_inputs, list) and all(isinstance(x, str) for x in raw_inputs):
            client_inputs = list(raw_inputs)
        else:
            raise PluginError("Commission brief 'client_inputs' must be a list of strings")

        raw_context = brief.get("context_snapshot")
        if raw_context is None:
            reserved = {
                "steps",
                "studio_slug",
                "studio_rev_num",
                "step_key",
                "required_capabilities",
                "slot_cost",
                "priority",
                "deadline_at",
                "client_inputs",
                "requires_paid_spend",
                "max_usd",
                "webhook_url",
            }
            context_snapshot = {k: v for k, v in brief.items() if k not in reserved}
        elif isinstance(raw_context, Mapping):
            context_snapshot = dict(raw_context)
        else:
            raise PluginError("Commission brief 'context_snapshot' must be a JSON object")

        max_usd = _normalize_max_usd(brief.get("max_usd", "0"))
        resolved_webhook = brief.get("webhook_url", self._webhook_url)
        if resolved_webhook is not None:
            if not isinstance(resolved_webhook, str):
                raise PluginError("webhook_url must be a string")
            try:
                validate_safe_webhook_url(resolved_webhook, sidecar_url=self._base_url)
            except ValueError as exc:
                raise PluginError(str(exc)) from exc

        order_body: dict[str, object] = {
            "idempotency_key": idem,
            "client_id": self._client_id,
            "external_ref": ref,
            "priority": raw_priority,
            "client_inputs": client_inputs,
            "context_snapshot": context_snapshot,
            "steps": steps,
            "requires_paid_spend": requires_paid_spend,
            "max_usd": max_usd,
        }
        if brief.get("deadline_at") is not None:
            order_body["deadline_at"] = str(brief["deadline_at"])
        if resolved_webhook is not None:
            order_body["webhook_url"] = resolved_webhook

        response = await self._send(
            "POST",
            f"{self._base_url}{ORDERS_PATH}",
            content=canonical_json(order_body),
            headers={"Idempotency-Key": idem},
        )
        body = self._parse_json(response, context="Lumen Studio order creation")
        if not isinstance(body, dict) or not body.get("id"):
            raise PluginError("Lumen Studio order response must be a JSON object containing 'id'")
        result = dict(body)
        result["studio_order_id"] = str(body["id"])
        return result

    async def request_rework(
        self,
        studio_order_id: str,
        reason: str,
        *,
        notes: Mapping[str, object] | None = None,
        idempotency_key: str,
    ) -> dict[str, object]:
        """Request targeted DAG rework via `POST /api/v1/orders/{order_id}/rework`."""
        order_id = _validate_order_id(studio_order_id)
        idem = _require_match(idempotency_key, _IDEMPOTENCY_KEY_RE, field="idempotency_key")
        cleaned_reason = reason.strip()
        if not cleaned_reason:
            raise PluginError("Rework reason must be non-empty")

        raw_target = (notes or {}).get("target_step_key", "produce")
        target_step_key = _require_match(
            str(raw_target),
            _STEP_KEY_RE,
            field="target_step_key",
        )
        rework_body: dict[str, object] = {
            "target_step_key": target_step_key,
            "note": cleaned_reason,
            "idempotency_key": idem,
        }
        path = ORDER_REWORK_PATH.format(order_id=quote(order_id, safe=""))
        response = await self._send(
            "POST",
            f"{self._base_url}{path}",
            content=canonical_json(rework_body),
            headers={"Idempotency-Key": idem},
        )
        body = self._parse_json(response, context="Lumen Studio rework")
        if not isinstance(body, dict) or "rewound_task_ids" not in body:
            raise PluginError(
                "Lumen Studio rework response must be a JSON object containing 'rewound_task_ids'"
            )
        return dict(body)

    async def get_order_status(self, studio_order_id: str) -> Mapping[str, object]:
        """Fetch live order state from `GET /api/v1/orders/{order_id}`."""
        order_id = _validate_order_id(studio_order_id)
        path = ORDER_STATUS_PATH.format(order_id=quote(order_id, safe=""))
        response = await self._send("GET", f"{self._base_url}{path}")
        body = self._parse_json(response, context="Lumen Studio order status")
        if not isinstance(body, dict) or str(body.get("id", "")) != order_id:
            raise PluginError("Lumen Studio order status response must echo the requested order id")
        return body

    async def get_order_costs(self, studio_order_id: str) -> dict[str, object]:
        """Fetch settled ledger cost receipt from `GET /api/v1/orders/{order_id}/costs`."""
        order_id = _validate_order_id(studio_order_id)
        path = ORDER_COSTS_PATH.format(order_id=quote(order_id, safe=""))
        response = await self._send("GET", f"{self._base_url}{path}")
        body = self._parse_json(response, context="Lumen Studio order costs")
        if (
            not isinstance(body, dict)
            or "total_usd" not in body
            or not isinstance(body.get("entries"), list)
        ):
            raise PluginError(
                "Lumen Studio order costs response must contain 'total_usd' and 'entries'"
            )
        return dict(body)

    def verify_signature(self, payload_bytes: bytes, signature: str, secret: str) -> bool:
        """Verify canonical JSON HMAC-SHA256 `X-Lumen-Signature-256` from Lumen Studio."""
        return verify_webhook_signature(payload_bytes, signature, secret)

    def parse_and_verify_webhook(
        self,
        raw_body: bytes,
        *,
        signature: str,
        secret: str | None = None,
    ) -> dict[str, object]:
        """Verify a signed delivery/progress webhook and return its decoded JSON envelope."""
        effective_secret = (
            secret
            if secret is not None
            else (self._signing_secret.get_secret_value() if self._signing_secret else "")
        )
        if not effective_secret:
            raise PluginError(f"Webhook signing secret is not configured ({SIGNING_KEY_ENV})")
        if not self.verify_signature(raw_body, signature, effective_secret):
            raise PluginError("Invalid X-Lumen-Signature-256 webhook signature")
        try:
            decoded = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise PluginError("Lumen Studio webhook body is not valid UTF-8 JSON") from exc
        if not isinstance(decoded, dict):
            raise PluginError("Lumen Studio webhook body must be a JSON object")
        return decoded

    async def _send(
        self,
        method: str,
        url: str,
        *,
        content: bytes | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> httpx.Response:
        req_headers: dict[str, str] = {}
        if content is not None:
            req_headers["Content-Type"] = "application/json"
        if self._auth_token is not None:
            req_headers[self._sidecar.auth_header] = f"Bearer {self._auth_token.get_secret_value()}"
        if headers:
            req_headers.update(headers)
        async with httpx.AsyncClient(transport=self._transport, timeout=self._timeout) as client:
            response = await client.request(method, url, content=content, headers=req_headers)
        response.raise_for_status()
        return response

    @staticmethod
    def _parse_json(response: httpx.Response, *, context: str) -> object:
        try:
            return response.json()
        except ValueError as exc:
            raise PluginError(f"{context} response is not valid JSON") from exc
