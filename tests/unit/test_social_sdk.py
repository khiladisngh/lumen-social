from __future__ import annotations

import ast
import hashlib
import hmac
import json
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from botocore.exceptions import ClientError
from pydantic import SecretStr, ValidationError
from typer.testing import CliRunner

from lumen_social.domain.analytics import AnalyticsSnapshotSpec
from lumen_social.domain.types import (
    DeliveryState,
    GateRejectedError,
    Platform,
    PostType,
    PublisherBackend,
    TextLimitError,
)
from lumen_social.infra.logging import configure_logging
from lumen_social.infra.transit import (
    DEFAULT_TRANSIT_TTL_SECONDS,
    MAX_TRANSIT_TTL_SECONDS,
    R2TransitConfig,
    R2TransitError,
    R2TransitRecordPayload,
    R2TransitStore,
    S3ClientProtocol,
    build_r2_s3_client,
    build_r2_transit_record_payload,
    persist_staged_record,
)
from lumen_social.sdk import (
    DEFAULT_ENTRY_POINT_GROUP,
    AnalyticsProviderPlugin,
    PluginConformanceError,
    PluginError,
    PluginKind,
    PluginManifest,
    PluginRegistry,
    PublisherPlugin,
    PublishReceipt,
    PublishRequest,
    RemoteDeleteReceipt,
    SidecarSpec,
    SidecarTransport,
    StudioProviderPlugin,
    assert_analytics_provider_plugin_conforms,
    assert_publisher_plugin_conforms,
    assert_studio_provider_plugin_conforms,
    canonical_json,
    sign_webhook_payload,
    validate_safe_url,
    validate_safe_webhook_url,
    verify_webhook_signature,
)
from lumen_social.surfaces.cli.main import app as cli_app


class _FakeEntryPoint:
    def __init__(self, name: str, target: object) -> None:
        self.name = name
        self._target = target

    def load(self) -> object:
        return self._target


class _DemoStudioProviderPlugin:
    def __init__(
        self,
        *,
        kind: PluginKind = PluginKind.STUDIO_PROVIDER,
        reject_valid: bool = False,
        accept_tampered: bool = False,
        accept_wrong_secret: bool = False,
        accept_empty_sig: bool = False,
    ) -> None:
        self._kind = kind
        self._reject_valid = reject_valid
        self._accept_tampered = accept_tampered
        self._accept_wrong_secret = accept_wrong_secret
        self._accept_empty_sig = accept_empty_sig

    @property
    def manifest(self) -> PluginManifest:
        return PluginManifest(
            plugin_id="lumen-studio-demo",
            kind=self._kind,
            version="0.1.0",
            display_name="Demo Studio Provider",
            sidecar=SidecarSpec(
                transport=SidecarTransport.HTTP_OPENAPI,
                endpoint="http://lumen-studio:8796",
            ),
        )

    async def submit_commission(
        self,
        external_ref: str,
        brief: Mapping[str, object],
        *,
        idempotency_key: str,
    ) -> dict[str, object]:
        return {
            "external_ref": external_ref,
            "idempotency_key": idempotency_key,
            "brief": dict(brief),
            "studio_order_id": str(uuid4()),
        }

    async def request_rework(
        self,
        studio_order_id: str,
        reason: str,
        *,
        notes: Mapping[str, object] | None = None,
        idempotency_key: str,
    ) -> dict[str, object]:
        return {
            "studio_order_id": studio_order_id,
            "reason": reason,
            "notes": dict(notes or {}),
            "idempotency_key": idempotency_key,
        }

    async def get_order_status(self, studio_order_id: str) -> Mapping[str, object]:
        return {"studio_order_id": studio_order_id, "status": "in_production"}

    def verify_signature(self, payload_bytes: bytes, signature: str, secret: str) -> bool:
        if self._reject_valid:
            return False
        if self._accept_tampered and b"tampered" in payload_bytes:
            return True
        if self._accept_wrong_secret and secret.startswith("wrong-"):
            return True
        if self._accept_empty_sig and signature == "":
            return True
        return verify_webhook_signature(payload_bytes, signature, secret)


class _DemoPublisherPlugin:
    def __init__(
        self,
        *,
        kind: PluginKind = PluginKind.PUBLISHER,
        backend_val: object = PublisherBackend.DIRECT,
        platforms: frozenset[Platform] | None = None,
        manifest_platforms: tuple[Platform, ...] = (Platform.YOUTUBE, Platform.INSTAGRAM),
    ) -> None:
        self._kind = kind
        self._backend_val = backend_val
        self._platforms = (
            frozenset({Platform.YOUTUBE, Platform.INSTAGRAM}) if platforms is None else platforms
        )
        self._manifest_platforms = manifest_platforms

    @property
    def manifest(self) -> PluginManifest:
        return PluginManifest(
            plugin_id="direct-demo",
            kind=self._kind,
            version="0.1.0",
            display_name="Demo Direct Publisher",
            supported_platforms=self._manifest_platforms,
        )

    def backend(self) -> PublisherBackend:
        return cast(PublisherBackend, self._backend_val)

    def supported_platforms(self) -> frozenset[Platform]:
        return self._platforms

    async def publish_or_schedule(
        self,
        request: PublishRequest,
        *,
        credentials: Mapping[str, object],
        transit_urls: Mapping[str, str] | None = None,
    ) -> PublishReceipt:
        _ = (credentials, transit_urls)
        return PublishReceipt(
            state=DeliveryState.SCHEDULED if request.scheduled_for else DeliveryState.PUBLISHED,
            remote_post_id="remote-123",
            scheduled_for=request.scheduled_for,
            ai_disclosure_sent=request.ai_disclosure,
        )

    async def delete_remote(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> RemoteDeleteReceipt:
        _ = credentials
        return RemoteDeleteReceipt(deleted=True, platform=platform, remote_post_id=remote_post_id)

    async def get_delivery_status(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> Mapping[str, object]:
        _ = credentials
        return {"platform": platform.value, "remote_post_id": remote_post_id, "state": "published"}


class _DemoAnalyticsProviderPlugin:
    def __init__(
        self,
        *,
        kind: PluginKind = PluginKind.ANALYTICS_PROVIDER,
        platforms: frozenset[Platform] | None = None,
        manifest_platforms: tuple[Platform, ...] = (Platform.YOUTUBE,),
    ) -> None:
        self._kind = kind
        self._platforms = frozenset({Platform.YOUTUBE}) if platforms is None else platforms
        self._manifest_platforms = manifest_platforms

    @property
    def manifest(self) -> PluginManifest:
        return PluginManifest(
            plugin_id="yt-analytics-demo",
            kind=self._kind,
            version="0.1.0",
            display_name="Demo YouTube Analytics",
            supported_platforms=self._manifest_platforms,
        )

    def supported_platforms(self) -> frozenset[Platform]:
        return self._platforms

    async def fetch_post_metrics(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> AnalyticsSnapshotSpec:
        _ = credentials
        return AnalyticsSnapshotSpec(
            platform=platform,
            remote_post_id=remote_post_id,
            captured_at=datetime.now(UTC),
            views=1200,
        )

    async def fetch_channel_summary(
        self,
        *,
        platform: Platform,
        external_account_id: str,
        credentials: Mapping[str, object],
    ) -> Mapping[str, object]:
        _ = credentials
        return {"platform": platform.value, "account": external_account_id, "subscribers": 5000}


class _BrokenMissingMethodsPlugin:
    @property
    def manifest(self) -> PluginManifest:
        return PluginManifest(
            plugin_id="broken-plugin",
            kind=PluginKind.PUBLISHER,
            version="0.1.0",
            display_name="Broken Publisher",
        )


def test_protocols_and_conformance_pass_and_failure_cases() -> None:
    studio_plugin = _DemoStudioProviderPlugin()
    publisher_plugin = _DemoPublisherPlugin()
    analytics_plugin = _DemoAnalyticsProviderPlugin()

    assert isinstance(studio_plugin, StudioProviderPlugin)
    assert isinstance(publisher_plugin, PublisherPlugin)
    assert isinstance(analytics_plugin, AnalyticsProviderPlugin)

    assert assert_studio_provider_plugin_conforms(studio_plugin).plugin_id == "lumen-studio-demo"
    assert assert_publisher_plugin_conforms(publisher_plugin).plugin_id == "direct-demo"
    assert assert_analytics_provider_plugin_conforms(analytics_plugin).plugin_id == (
        "yt-analytics-demo"
    )

    # StudioProvider conformance failure cases.
    with pytest.raises(PluginConformanceError, match="StudioProviderPlugin"):
        assert_studio_provider_plugin_conforms(object())
    with pytest.raises(PluginConformanceError, match="studio_provider"):
        assert_studio_provider_plugin_conforms(_DemoStudioProviderPlugin(kind=PluginKind.PUBLISHER))
    with pytest.raises(PluginConformanceError, match="rejected a valid"):
        assert_studio_provider_plugin_conforms(_DemoStudioProviderPlugin(reject_valid=True))
    with pytest.raises(PluginConformanceError, match="tampered payload"):
        assert_studio_provider_plugin_conforms(_DemoStudioProviderPlugin(accept_tampered=True))
    with pytest.raises(PluginConformanceError, match="invalid signing secret"):
        assert_studio_provider_plugin_conforms(_DemoStudioProviderPlugin(accept_wrong_secret=True))
    with pytest.raises(PluginConformanceError, match="empty signature"):
        assert_studio_provider_plugin_conforms(_DemoStudioProviderPlugin(accept_empty_sig=True))

    # Publisher conformance failure cases.
    with pytest.raises(PluginConformanceError, match="PublisherPlugin"):
        assert_publisher_plugin_conforms(_BrokenMissingMethodsPlugin())
    with pytest.raises(PluginConformanceError, match="publisher"):
        assert_publisher_plugin_conforms(_DemoPublisherPlugin(kind=PluginKind.STUDIO_PROVIDER))
    with pytest.raises(PluginConformanceError, match="PublisherBackend"):
        assert_publisher_plugin_conforms(_DemoPublisherPlugin(backend_val="not-a-backend"))
    with pytest.raises(PluginConformanceError, match="non-empty frozenset"):
        assert_publisher_plugin_conforms(_DemoPublisherPlugin(platforms=frozenset()))
    with pytest.raises(PluginConformanceError, match="disagrees"):
        assert_publisher_plugin_conforms(
            _DemoPublisherPlugin(
                platforms=frozenset({Platform.YOUTUBE}),
                manifest_platforms=(Platform.INSTAGRAM,),
            )
        )

    # AnalyticsProvider conformance failure cases.
    with pytest.raises(PluginConformanceError, match="AnalyticsProviderPlugin"):
        assert_analytics_provider_plugin_conforms(object())
    with pytest.raises(PluginConformanceError, match="analytics_provider"):
        assert_analytics_provider_plugin_conforms(
            _DemoAnalyticsProviderPlugin(kind=PluginKind.PUBLISHER)
        )
    with pytest.raises(PluginConformanceError, match="non-empty frozenset"):
        assert_analytics_provider_plugin_conforms(
            _DemoAnalyticsProviderPlugin(platforms=frozenset())
        )
    with pytest.raises(PluginConformanceError, match="disagrees"):
        assert_analytics_provider_plugin_conforms(
            _DemoAnalyticsProviderPlugin(
                platforms=frozenset({Platform.YOUTUBE}),
                manifest_platforms=(Platform.THREADS,),
            )
        )


def test_publish_request_and_receipt_enforce_domain_guardrails() -> None:
    req = PublishRequest(
        delivery_id=uuid4(),
        slot_id=uuid4(),
        platform=Platform.YOUTUBE,
        post_type=PostType.YOUTUBE_SHORT,
        external_account_id="UC_channel_ok",
        idempotency_key="del-1",
        title="How Grid Storage Scales",
        text="Primary source data breakdown.",
        scheduled_for=datetime(2026, 12, 20, 12, 0, tzinfo=UTC),
        ai_disclosure=False,
        made_for_kids=False,
    )
    assert req.platform == Platform.YOUTUBE

    with pytest.raises(ValidationError):
        PublishRequest(
            delivery_id=uuid4(),
            slot_id=uuid4(),
            platform=Platform.YOUTUBE,
            post_type=PostType.INSTAGRAM_REEL,
            external_account_id="UC_channel_ok",
            idempotency_key="del-bad-post-type",
        )

    with pytest.raises(GateRejectedError):
        PublishRequest(
            delivery_id=uuid4(),
            slot_id=uuid4(),
            platform=Platform.YOUTUBE,
            post_type=PostType.YOUTUBE_SHORT,
            external_account_id="UC_channel_ok",
            idempotency_key="del-ai-attr",
            title="Made with AI grid video",
        )

    with pytest.raises(TextLimitError):
        PublishRequest(
            delivery_id=uuid4(),
            slot_id=uuid4(),
            platform=Platform.THREADS,
            post_type=PostType.THREADS_TEXT,
            external_account_id="th-1",
            idempotency_key="del-too-long",
            text="x" * 501,
        )

    with pytest.raises(ValidationError):
        PublishRequest(
            delivery_id=uuid4(),
            slot_id=uuid4(),
            platform=Platform.YOUTUBE,
            post_type=PostType.YOUTUBE_SHORT,
            external_account_id="UC_channel_ok",
            idempotency_key="del-bad-bool",
            ai_disclosure=cast(Any, "false"),
        )

    with pytest.raises(ValidationError):
        RemoteDeleteReceipt(
            deleted=cast(Any, 1),
            platform=Platform.YOUTUBE,
            remote_post_id="vid-1",
        )


def test_plugin_registry_discover_validates_and_rejects_broken_or_duplicate_plugins() -> None:
    assert DEFAULT_ENTRY_POINT_GROUP == "lumen_social.plugins"

    analytics_instance = _DemoAnalyticsProviderPlugin()
    registry = PluginRegistry.discover(
        group="lumen_social.plugins",
        entry_points_provider=lambda: [
            _FakeEntryPoint("studio", _DemoStudioProviderPlugin),
            _FakeEntryPoint("publisher", lambda: _DemoPublisherPlugin()),
            _FakeEntryPoint("analytics", analytics_instance),
        ],
    )

    assert [(m.kind, m.plugin_id) for m in registry.list_all()] == [
        (PluginKind.ANALYTICS_PROVIDER, "yt-analytics-demo"),
        (PluginKind.PUBLISHER, "direct-demo"),
        (PluginKind.STUDIO_PROVIDER, "lumen-studio-demo"),
    ]
    assert [m.plugin_id for m in registry.list_by_kind(PluginKind.PUBLISHER)] == ["direct-demo"]
    assert registry.get(PluginKind.ANALYTICS_PROVIDER, "yt-analytics-demo") is analytics_instance

    with pytest.raises(PluginError, match="not registered"):
        registry.get(PluginKind.PUBLISHER, "nonexistent")

    with pytest.raises(PluginConformanceError, match=r"\.manifest"):
        registry.register(object())

    with pytest.raises(PluginConformanceError, match="PublisherPlugin"):
        registry.register(_BrokenMissingMethodsPlugin())

    with pytest.raises(PluginError, match="Duplicate plugin"):
        registry.register(_DemoPublisherPlugin())


def test_canonical_json_hmac_sha256_parity_and_tamper_rejection() -> None:
    secret = "webhook-parity-signing-secret-min-32-bytes!!"
    payload_a: dict[str, object] = {
        "payload": {"pct": 50, "external_ref": "slot:2026-12-18.01"},
        "event_type": "order.delivered",
        "idempotency_key": "evt-001",
    }
    payload_b: dict[str, object] = {
        "event_type": "order.delivered",
        "idempotency_key": "evt-001",
        "payload": {"external_ref": "slot:2026-12-18.01", "pct": 50},
    }

    bytes_a = canonical_json(payload_a)
    bytes_b = canonical_json(payload_b)
    assert bytes_a == bytes_b
    assert bytes_a == (
        b'{"event_type":"order.delivered","idempotency_key":"evt-001",'
        b'"payload":{"external_ref":"slot:2026-12-18.01","pct":50}}'
    )

    # Exact byte-level parity with lumen-studio HMAC-SHA256 formula.
    expected_sig = "sha256=" + hmac.new(secret.encode("utf-8"), bytes_a, hashlib.sha256).hexdigest()
    sig_from_dict = sign_webhook_payload(payload_a, secret)
    sig_from_bytes = sign_webhook_payload(bytes_b, secret)
    assert sig_from_dict == expected_sig
    assert sig_from_bytes == expected_sig

    assert verify_webhook_signature(payload_a, sig_from_bytes, secret) is True
    assert verify_webhook_signature(bytes_a, sig_from_dict, secret) is True

    # Tamper and fail-closed rejection checks.
    tampered_bytes = bytes_a.replace(b'"pct":50', b'"pct":99')
    tampered_sig = sig_from_bytes[:-1] + ("1" if sig_from_bytes[-1] == "0" else "0")
    assert verify_webhook_signature(tampered_bytes, sig_from_bytes, secret) is False
    assert verify_webhook_signature(bytes_a, tampered_sig, secret) is False
    assert verify_webhook_signature(bytes_a, "invalid-prefix", secret) is False
    assert verify_webhook_signature(bytes_a, "", secret) is False
    assert verify_webhook_signature(bytes_a, sig_from_bytes, "") is False
    assert verify_webhook_signature(bytes_a, sig_from_bytes, "wrong-secret") is False

    with pytest.raises(ValueError, match="non-empty"):
        sign_webhook_payload(bytes_a, "")

    with pytest.raises(ValueError):
        canonical_json({"bad": float("nan")})


@pytest.mark.parametrize(
    "bad_url",
    [
        "ftp://lumen-studio:8796/api",
        "javascript:alert(1)",
        "not-a-url",
        "https:///missing-host",
        "https://user:pass@studio.internal/api",
        "http://svc:pw@lumen-studio:8796",
        "https://studio.internal/api#frag",
        "https://studio.internal:99999/api",
        " https://studio.internal/api",
        "https://studio.internal/api\n",
        "https://studio.internal/a b",
    ],
)
def test_sidecar_spec_and_safe_url_validation_reject_unsafe_urls(bad_url: str) -> None:
    with pytest.raises(ValueError):
        validate_safe_url(bad_url)
    with pytest.raises(ValidationError):
        SidecarSpec(transport=SidecarTransport.HTTP_OPENAPI, endpoint=bad_url)
    with pytest.raises(ValidationError):
        SidecarSpec(transport=SidecarTransport.MCP_STREAMABLE_HTTP, endpoint=bad_url)


def test_sidecar_spec_valid_transports_and_webhook_url_policy() -> None:
    http_spec = SidecarSpec(
        transport=SidecarTransport.HTTP_OPENAPI,
        endpoint="http://lumen-studio:8796",
    )
    assert http_spec.hmac_header == "X-Lumen-Signature-256"
    assert http_spec.auth_header == "Authorization"

    mcp_spec = SidecarSpec(
        transport=SidecarTransport.MCP_STREAMABLE_HTTP,
        endpoint="https://studio.example/mcp",
    )
    assert mcp_spec.transport == SidecarTransport.MCP_STREAMABLE_HTTP

    cli_spec = SidecarSpec(transport=SidecarTransport.CLI_JSON, endpoint="lumen-studio-cli")
    assert cli_spec.endpoint == "lumen-studio-cli"

    for bad_cli in ("../escape/tool", "cli with space", "cli\n"):
        with pytest.raises(ValidationError):
            SidecarSpec(transport=SidecarTransport.CLI_JSON, endpoint=bad_cli)

    assert (
        validate_safe_webhook_url(
            "https://social.example/api/v1/commissions/webhooks",
            sidecar_url="http://lumen-studio:8796",
        )
        == "https://social.example/api/v1/commissions/webhooks"
    )
    assert (
        validate_safe_webhook_url(
            "http://lumen-studio:8796/webhooks",
            sidecar_url="http://lumen-studio:8796",
        )
        == "http://lumen-studio:8796/webhooks"
    )
    with pytest.raises(ValueError, match="https"):
        validate_safe_webhook_url(
            "http://attacker.example/hook",
            sidecar_url="http://lumen-studio:8796",
        )


def test_sdk_layer_forbids_io_and_infra_imports() -> None:
    sdk_dir = Path(__file__).resolve().parents[2] / "src" / "lumen_social" / "sdk"
    forbidden_roots = {
        "alembic",
        "asyncio",
        "boto3",
        "botocore",
        "cryptography",
        "fastapi",
        "fastmcp",
        "httpx",
        "lumen_social.app",
        "lumen_social.infra",
        "lumen_social.surfaces",
        "os",
        "pathlib",
        "psycopg",
        "requests",
        "socket",
        "sqlalchemy",
        "structlog",
        "subprocess",
        "typer",
    }

    sdk_files = sorted(sdk_dir.glob("*.py"))
    assert len(sdk_files) == 5

    for py_file in sdk_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    root = alias.name.split(".")[0]
                    assert root not in forbidden_roots, (
                        f"Forbidden import {alias.name} in {py_file}"
                    )
            elif isinstance(node, ast.ImportFrom) and node.module:
                for bad in forbidden_roots:
                    assert node.module != bad and not node.module.startswith(f"{bad}."), (
                        f"Forbidden import-from {node.module} in {py_file}"
                    )


class _MockS3Client:
    """In-memory S3 client implementing S3ClientProtocol for unit testing R2TransitStore."""

    def __init__(
        self,
        *,
        signature_marker: str = "sig_mock_marker_9f8e7d6c5b4a",
        fail_put: Exception | None = None,
        fail_presign: Exception | None = None,
        fail_delete_keys: dict[str, Exception] | None = None,
        fail_head: Exception | None = None,
    ) -> None:
        self.objects: dict[tuple[str, str], dict[str, Any]] = {}
        self.signature_marker = signature_marker
        self.fail_put = fail_put
        self.fail_presign = fail_presign
        self.fail_delete_keys = dict(fail_delete_keys or {})
        self.fail_head = fail_head
        self.presigned_calls: list[tuple[str, dict[str, Any] | None, int]] = []

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        if self.fail_put is not None:
            raise self.fail_put
        bucket = str(kwargs["Bucket"])
        key = str(kwargs["Key"])
        self.objects[(bucket, key)] = {
            "Body": kwargs["Body"],
            "ContentType": kwargs.get("ContentType", "application/octet-stream"),
        }
        return {"ETag": "mock-etag"}

    def delete_object(self, **kwargs: Any) -> dict[str, Any]:
        bucket = str(kwargs["Bucket"])
        key = str(kwargs["Key"])
        if key in self.fail_delete_keys:
            raise self.fail_delete_keys[key]
        self.objects.pop((bucket, key), None)
        return {"DeleteMarker": True}

    def head_object(self, **kwargs: Any) -> dict[str, Any]:
        if self.fail_head is not None:
            raise self.fail_head
        bucket = str(kwargs["Bucket"])
        key = str(kwargs["Key"])
        if (bucket, key) not in self.objects:
            raise ClientError(
                {
                    "Error": {"Code": "404", "Message": "Not Found"},
                    "ResponseMetadata": {"HTTPStatusCode": 404},
                },
                "HeadObject",
            )
        return {"ContentLength": len(self.objects[(bucket, key)]["Body"])}

    def generate_presigned_url(
        self,
        client_method: str,
        Params: dict[str, Any] | None = None,
        ExpiresIn: int = 3600,
    ) -> str:
        self.presigned_calls.append((client_method, Params, ExpiresIn))
        if self.fail_presign is not None:
            raise self.fail_presign
        params = Params or {}
        bucket = params.get("Bucket", "bucket")
        key = params.get("Key", "key")
        return (
            f"https://private-r2.example/{bucket}/{key}"
            f"?X-Amz-Algorithm=AWS4-HMAC-SHA256"
            f"&X-Amz-Credential=AKIA_FAKE_CRED"
            f"&X-Amz-Signature={self.signature_marker}"
            f"&X-Amz-Expires={ExpiresIn}"
        )


class _MockTransitRepo:
    def __init__(self) -> None:
        self.rows: dict[str, R2TransitRecordPayload] = {}

    async def create(
        self,
        *,
        r2_key: str,
        content_sha256: str,
        content_type: str,
        size_bytes: int,
        expires_at: datetime,
        delivery_id: UUID | None = None,
    ) -> R2TransitRecordPayload:
        row = R2TransitRecordPayload(
            r2_key=r2_key,
            delivery_id=delivery_id,
            content_sha256=content_sha256,
            content_type=content_type,
            size_bytes=size_bytes,
            expires_at=expires_at,
        )
        self.rows[r2_key] = row
        return row

    async def mark_deleted(self, r2_key: str, *, deleted_at: datetime | None = None) -> None:
        existing = self.rows[r2_key]
        self.rows[r2_key] = existing.model_copy(
            update={"deleted_at": deleted_at or datetime.now(UTC)}
        )

    async def list_expired_undeleted(self, now: datetime) -> list[R2TransitRecordPayload]:
        return [
            row for row in self.rows.values() if row.deleted_at is None and row.expires_at <= now
        ]


def test_r2_config_and_build_s3_client_sigv4_path_style(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    def _fake_boto3_client(service: str, **kwargs: Any) -> _MockS3Client:
        captured["service"] = service
        captured["kwargs"] = kwargs
        return _MockS3Client()

    monkeypatch.setattr("lumen_social.infra.transit.r2.boto3.client", _fake_boto3_client)

    cfg = R2TransitConfig(
        bucket="lumen-private-transit",
        endpoint="https://acct123.r2.cloudflarestorage.com/",
        access_key_id=SecretStr("r2-access-key-secret-value"),
        secret_access_key=SecretStr("r2-secret-key-secret-value"),
        default_ttl_seconds=DEFAULT_TRANSIT_TTL_SECONDS,
    )
    rendered = repr(cfg) + cfg.model_dump_json()
    assert "r2-access-key-secret-value" not in rendered
    assert "r2-secret-key-secret-value" not in rendered

    client = build_r2_s3_client(cfg)
    assert isinstance(client, S3ClientProtocol)
    assert captured["service"] == "s3"
    assert captured["kwargs"]["endpoint_url"] == "https://acct123.r2.cloudflarestorage.com"
    assert captured["kwargs"]["region_name"] == "auto"
    assert captured["kwargs"]["config"].signature_version == "s3v4"
    assert captured["kwargs"]["config"].s3 == {"addressing_style": "path"}

    with pytest.raises(ValidationError):
        R2TransitConfig(
            bucket="bad/bucket",
            endpoint="https://acct123.r2.cloudflarestorage.com",
            access_key_id=SecretStr("k"),
            secret_access_key=SecretStr("s"),
        )
    with pytest.raises(ValidationError):
        R2TransitConfig(
            bucket="ok-bucket",
            endpoint="https://acct123.r2.cloudflarestorage.com",
            access_key_id=SecretStr("k"),
            secret_access_key=SecretStr("s"),
            default_ttl_seconds=MAX_TRANSIT_TTL_SECONDS + 1,
        )


@pytest.mark.asyncio
async def test_r2_transit_upload_cleanup_db_helpers_and_zero_presigned_url_in_logs(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging("INFO")
    sig_token = "ULTRA_SECRET_PRESIGN_TOKEN_ABC987654321"
    mock_s3 = _MockS3Client(signature_marker=sig_token)
    assert isinstance(mock_s3, S3ClientProtocol)
    store = R2TransitStore(
        bucket="lumen-private-transit",
        s3_client=mock_s3,
        default_ttl_seconds=300,
    )
    repo = _MockTransitRepo()

    video_file = tmp_path / "episode 01 final.mp4"
    video_bytes = b"\x00\x00\x00\x18ftypmp42demo-video-payload"
    video_file.write_bytes(video_bytes)

    delivery_id = uuid4()
    t0 = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    staged = store.stage_file(video_file, delivery_id=delivery_id, ttl_seconds=120, now=t0)

    assert store.object_exists(staged.r2_key) is True
    assert staged.content_sha256 == hashlib.sha256(video_bytes).hexdigest()
    assert staged.size_bytes == len(video_bytes)
    assert staged.content_type == "video/mp4"
    assert staged.expires_at == t0 + timedelta(seconds=120)
    assert mock_s3.presigned_calls[-1][2] == 120

    # Presigned URL is explicitly revealed only via reveal_presigned_url(); never via repr/JSON/DB.
    revealed_url = staged.reveal_presigned_url()
    assert sig_token in revealed_url
    assert revealed_url not in repr(staged)
    assert revealed_url not in str(staged)
    assert revealed_url not in staged.model_dump_json()
    assert sig_token not in repr(staged)
    assert sig_token not in staged.model_dump_json()

    db_payload = build_r2_transit_record_payload(staged)
    assert db_payload == staged.to_db_record()
    assert set(db_payload.to_repo_kwargs()) == {
        "r2_key",
        "delivery_id",
        "content_sha256",
        "content_type",
        "size_bytes",
        "expires_at",
    }
    assert sig_token not in db_payload.model_dump_json()

    persisted = await persist_staged_record(repo, staged)
    assert persisted.r2_key == staged.r2_key

    # Immediate cleanup deletes from R2 and marks DB row deleted.
    assert await store.cleanup_and_mark_deleted(staged.r2_key, repo=repo) is True
    assert store.object_exists(staged.r2_key) is False
    assert repo.rows[staged.r2_key].deleted_at is not None

    # Context manager guarantees immediate cleanup even on exception.
    with (
        pytest.raises(RuntimeError, match="meta ingest failed"),
        store.staged_file(video_file, delivery_id=delivery_id, ttl_seconds=60) as temp_obj,
    ):
        ctx_key = temp_obj.r2_key
        assert store.object_exists(ctx_key) is True
        raise RuntimeError("meta ingest failed")
    assert store.object_exists(ctx_key) is False

    # Expire stale objects deletes only expired & undeleted entries.
    expired_obj = store.stage_bytes(b"old", filename="old.jpg", ttl_seconds=60, now=t0)
    fresh_obj = store.stage_bytes(b"new", filename="new.jpg", ttl_seconds=600, now=t0)
    await persist_staged_record(repo, expired_obj)
    await persist_staged_record(repo, fresh_obj)

    report = await store.expire_stale_from_repo(repo, now=t0 + timedelta(seconds=120))
    assert report.cleaned_keys == (expired_obj.r2_key,)
    assert report.failed == {}
    assert store.object_exists(expired_obj.r2_key) is False
    assert store.object_exists(fresh_obj.r2_key) is True
    assert repo.rows[expired_obj.r2_key].deleted_at is not None
    assert repo.rows[fresh_obj.r2_key].deleted_at is None

    # Validate ZERO presigned URLs or tokens leaked into any structlog record!
    logs_out = capsys.readouterr().out
    assert logs_out.strip() != ""
    for line in logs_out.strip().splitlines():
        parsed = json.loads(line)
        assert "presigned_url" not in parsed
    assert revealed_url not in logs_out
    assert sig_token not in logs_out
    assert "X-Amz-Signature" not in logs_out
    assert "https://private-r2.example" not in logs_out


def test_r2_transit_scrubs_presigned_urls_from_exceptions_and_rolls_back_orphans(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging("INFO")
    leaked_sig = "SECRET_SIG_NEVER_LEAK_777"
    leaked_url = (
        f"https://private-r2.example/bucket/transit/obj.mp4"
        f"?X-Amz-Credential=AKIA_SECRET&X-Amz-Signature={leaked_sig}"
    )

    # Presign failure must rollback uploaded orphan object AND scrub URL from error & logs.
    s3_presign_fail = _MockS3Client(fail_presign=RuntimeError(f"Signing failed for {leaked_url}"))
    store_presign_fail = R2TransitStore(bucket="private-bucket", s3_client=s3_presign_fail)
    with pytest.raises(R2TransitError) as exc_presign:
        store_presign_fail.stage_bytes(b"video", filename="clip.mp4")

    assert s3_presign_fail.objects == {}
    assert exc_presign.value.__cause__ is None
    assert leaked_url not in str(exc_presign.value)
    assert leaked_sig not in str(exc_presign.value)
    assert "[REDACTED_URL]" in str(exc_presign.value)

    # Delete failure during expire_stale_objects must record scrubbed error and keep sweeping.
    t0 = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    s3_partial = _MockS3Client()
    store_partial = R2TransitStore(bucket="private-bucket", s3_client=s3_partial)
    bad_obj = store_partial.stage_bytes(b"1", filename="bad.mp4", ttl_seconds=60, now=t0)
    ok_obj = store_partial.stage_bytes(b"2", filename="ok.mp4", ttl_seconds=60, now=t0)
    s3_partial.fail_delete_keys[bad_obj.r2_key] = RuntimeError(
        f"Delete failed while checking {leaked_url} with X-Amz-Signature={leaked_sig}"
    )

    report = store_partial.expire_stale_objects(
        [bad_obj.to_db_record(), ok_obj.to_db_record()],
        now=t0 + timedelta(seconds=120),
    )
    assert report.cleaned_keys == (ok_obj.r2_key,)
    assert bad_obj.r2_key in report.failed
    assert leaked_url not in report.failed[bad_obj.r2_key]
    assert leaked_sig not in report.failed[bad_obj.r2_key]

    logs_out = capsys.readouterr().out
    assert leaked_url not in logs_out
    assert leaked_sig not in logs_out
    assert "AKIA_SECRET" not in logs_out

    # Short TTL boundaries reject invalid values.
    for bad_ttl in (0, -5, MAX_TRANSIT_TTL_SECONDS + 1, True):
        with pytest.raises(ValueError):
            store_partial.stage_bytes(b"x", filename="x.mp4", ttl_seconds=cast(Any, bad_ttl))


def test_typer_cli_plugins_list_outputs_json(monkeypatch: pytest.MonkeyPatch) -> None:
    runner = CliRunner()

    expected_installed = [
        ("publisher", "direct-facebook"),
        ("publisher", "direct-instagram"),
        ("publisher", "direct-threads"),
        ("publisher", "direct-youtube"),
        ("publisher", "postsyncer"),
        ("studio_provider", "lumen-studio"),
    ]

    res_default = runner.invoke(cli_app, ["plugins", "list"])
    assert res_default.exit_code == 0, res_default.output
    assert [(m["kind"], m["plugin_id"]) for m in json.loads(res_default.stdout)] == (
        expected_installed
    )

    res_json = runner.invoke(cli_app, ["plugins", "list", "--json"])
    assert res_json.exit_code == 0, res_json.output
    assert [(m["kind"], m["plugin_id"]) for m in json.loads(res_json.stdout)] == expected_installed

    res_filtered = runner.invoke(cli_app, ["plugins", "list", "--kind", "publisher", "--json"])
    assert res_filtered.exit_code == 0, res_filtered.output
    assert [m["plugin_id"] for m in json.loads(res_filtered.stdout)] == [
        "direct-facebook",
        "direct-instagram",
        "direct-threads",
        "direct-youtube",
        "postsyncer",
    ]

    res_text = runner.invoke(cli_app, ["plugins", "list", "--no-json"])
    assert res_text.exit_code == 0, res_text.output
    for expected_line in (
        "publisher:direct-facebook (0.1.0)",
        "publisher:direct-instagram (0.1.0)",
        "publisher:direct-threads (0.1.0)",
        "publisher:direct-youtube (0.1.0)",
        "publisher:postsyncer (0.1.0)",
        "studio_provider:lumen-studio (0.1.0)",
    ):
        assert expected_line in res_text.stdout

    res_text_empty = runner.invoke(
        cli_app, ["plugins", "list", "--kind", "analytics_provider", "--no-json"]
    )
    assert res_text_empty.exit_code == 0, res_text_empty.output
    assert "No plugins discovered." in res_text_empty.stdout

    # Verify populated discovery + --kind filtering through CLI surface.
    populated = PluginRegistry()
    populated.register(_DemoStudioProviderPlugin())
    populated.register(_DemoPublisherPlugin())
    monkeypatch.setattr(
        PluginRegistry,
        "discover",
        classmethod(lambda cls, **_kwargs: populated),
    )

    res_all = runner.invoke(cli_app, ["plugins", "list", "--json"])
    assert res_all.exit_code == 0, res_all.output
    assert [(m["kind"], m["plugin_id"]) for m in json.loads(res_all.stdout)] == [
        ("publisher", "direct-demo"),
        ("studio_provider", "lumen-studio-demo"),
    ]

    res_pub = runner.invoke(cli_app, ["plugins", "list", "--kind", "publisher", "--json"])
    assert res_pub.exit_code == 0, res_pub.output
    assert [m["plugin_id"] for m in json.loads(res_pub.stdout)] == ["direct-demo"]

    res_text_populated = runner.invoke(cli_app, ["plugins", "list", "--no-json"])
    assert res_text_populated.exit_code == 0, res_text_populated.output
    assert "publisher:direct-demo (0.1.0)" in res_text_populated.stdout
    assert "studio_provider:lumen-studio-demo (0.1.0)" in res_text_populated.stdout
