from __future__ import annotations

import hashlib
import hmac
import json
import secrets
from collections.abc import Mapping

from lumen_social.domain.types import Platform, PublisherBackend
from lumen_social.sdk.manifest import PluginConformanceError, PluginKind, PluginManifest
from lumen_social.sdk.protocols import (
    AnalyticsProviderPlugin,
    PublisherPlugin,
    StudioProviderPlugin,
)


def canonical_json(data: Mapping[str, object]) -> bytes:
    """Serialize a JSON object deterministically for HMAC signing (parity with lumen-studio)."""
    return json.dumps(dict(data), sort_keys=True, separators=(",", ":"), allow_nan=False).encode(
        "utf-8"
    )


def _to_payload_bytes(payload: bytes | Mapping[str, object]) -> bytes:
    if isinstance(payload, bytes):
        return payload
    if isinstance(payload, Mapping):
        return canonical_json(payload)
    raise TypeError(f"Webhook payload must be bytes or Mapping, got {type(payload).__name__}")


def sign_webhook_payload(payload: bytes | Mapping[str, object], secret: str) -> str:
    """Compute a deterministic HMAC-SHA256 webhook signature header value (`sha256=<hex>`)."""
    if not secret:
        raise ValueError("Webhook signing secret must be non-empty")
    payload_bytes = _to_payload_bytes(payload)
    digest = hmac.new(secret.encode("utf-8"), payload_bytes, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def verify_webhook_signature(
    payload: bytes | Mapping[str, object],
    signature: str,
    secret: str,
) -> bool:
    """Verify an HMAC-SHA256 webhook signature using constant-time comparison."""
    if not secret or not isinstance(signature, str) or not signature.startswith("sha256="):
        return False
    expected = sign_webhook_payload(payload, secret)
    return hmac.compare_digest(signature, expected)


def assert_studio_provider_plugin_conforms(
    plugin: object,
    *,
    secret: str | None = None,
) -> PluginManifest:
    """Verify a StudioProviderPlugin enforces HMAC-SHA256 verification fail-closed."""
    if not isinstance(plugin, StudioProviderPlugin):
        raise PluginConformanceError(f"Plugin {plugin!r} does not implement StudioProviderPlugin")
    manifest = plugin.manifest
    if not isinstance(manifest, PluginManifest) or manifest.kind != PluginKind.STUDIO_PROVIDER:
        raise PluginConformanceError(
            "StudioProviderPlugin manifest must declare kind='studio_provider'"
        )

    signing_secret = secrets.token_hex(24) if secret is None else secret
    wrong_secret = f"wrong-{secrets.token_hex(24)}"
    sample_payload = canonical_json(
        {
            "event_type": "order.delivered",
            "idempotency_key": "conformance-order-delivered",
            "payload": {"external_ref": "slot-conformance"},
        }
    )
    valid_sig = sign_webhook_payload(sample_payload, signing_secret)
    if not plugin.verify_signature(sample_payload, valid_sig, signing_secret):
        raise PluginConformanceError("StudioProviderPlugin rejected a valid HMAC-SHA256 signature")
    if plugin.verify_signature(b'{"event_type":"tampered"}', valid_sig, signing_secret):
        raise PluginConformanceError("StudioProviderPlugin accepted a tampered payload")
    if plugin.verify_signature(sample_payload, valid_sig, wrong_secret):
        raise PluginConformanceError("StudioProviderPlugin accepted an invalid signing secret")
    if plugin.verify_signature(sample_payload, "", signing_secret):
        raise PluginConformanceError("StudioProviderPlugin accepted an empty signature")
    if plugin.verify_signature(sample_payload, valid_sig, ""):
        raise PluginConformanceError("StudioProviderPlugin accepted an empty signing secret")
    return manifest


def assert_publisher_plugin_conforms(plugin: object) -> PluginManifest:
    """Verify a PublisherPlugin declares a valid backend and non-empty platform set."""
    if not isinstance(plugin, PublisherPlugin):
        raise PluginConformanceError(f"Plugin {plugin!r} does not implement PublisherPlugin")
    manifest = plugin.manifest
    if not isinstance(manifest, PluginManifest) or manifest.kind != PluginKind.PUBLISHER:
        raise PluginConformanceError("PublisherPlugin manifest must declare kind='publisher'")

    backend = plugin.backend()
    if not isinstance(backend, PublisherBackend):
        raise PluginConformanceError("PublisherPlugin.backend() must return a PublisherBackend")

    platforms = plugin.supported_platforms()
    if (
        not isinstance(platforms, frozenset)
        or len(platforms) == 0
        or not all(isinstance(item, Platform) for item in platforms)
    ):
        raise PluginConformanceError(
            "PublisherPlugin.supported_platforms() must return a non-empty frozenset[Platform]"
        )

    if manifest.supported_platforms and set(manifest.supported_platforms) != set(platforms):
        raise PluginConformanceError(
            "PublisherPlugin manifest.supported_platforms disagrees with supported_platforms()"
        )
    return manifest


def assert_analytics_provider_plugin_conforms(plugin: object) -> PluginManifest:
    """Verify an AnalyticsProviderPlugin declares a non-empty supported platform set."""
    if not isinstance(plugin, AnalyticsProviderPlugin):
        raise PluginConformanceError(
            f"Plugin {plugin!r} does not implement AnalyticsProviderPlugin"
        )
    manifest = plugin.manifest
    if not isinstance(manifest, PluginManifest) or manifest.kind != PluginKind.ANALYTICS_PROVIDER:
        raise PluginConformanceError(
            "AnalyticsProviderPlugin manifest must declare kind='analytics_provider'"
        )

    platforms = plugin.supported_platforms()
    if (
        not isinstance(platforms, frozenset)
        or len(platforms) == 0
        or not all(isinstance(item, Platform) for item in platforms)
    ):
        raise PluginConformanceError(
            "AnalyticsProviderPlugin.supported_platforms() must return a non-empty "
            "frozenset[Platform]"
        )

    if manifest.supported_platforms and set(manifest.supported_platforms) != set(platforms):
        raise PluginConformanceError(
            "AnalyticsProviderPlugin manifest.supported_platforms disagrees with "
            "supported_platforms()"
        )
    return manifest
