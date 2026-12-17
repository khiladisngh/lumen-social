"""Typed plugin SDK contracts, discovery, and conformance assertions for Lumen Social."""

from lumen_social.sdk.conformance import (
    assert_analytics_provider_plugin_conforms,
    assert_publisher_plugin_conforms,
    assert_studio_provider_plugin_conforms,
    canonical_json,
    sign_webhook_payload,
    verify_webhook_signature,
)
from lumen_social.sdk.manifest import (
    PluginConformanceError,
    PluginError,
    PluginKind,
    PluginManifest,
    SidecarSpec,
    SidecarTransport,
    validate_safe_url,
    validate_safe_webhook_url,
)
from lumen_social.sdk.protocols import (
    PROTOCOL_BY_KIND,
    AnalyticsProviderPlugin,
    PublisherPlugin,
    PublishReceipt,
    PublishRequest,
    RemoteDeleteReceipt,
    StudioProviderPlugin,
)
from lumen_social.sdk.registry import DEFAULT_ENTRY_POINT_GROUP, EntryPointLike, PluginRegistry

__all__ = [
    "DEFAULT_ENTRY_POINT_GROUP",
    "PROTOCOL_BY_KIND",
    "AnalyticsProviderPlugin",
    "EntryPointLike",
    "PluginConformanceError",
    "PluginError",
    "PluginKind",
    "PluginManifest",
    "PluginRegistry",
    "PublishReceipt",
    "PublishRequest",
    "PublisherPlugin",
    "RemoteDeleteReceipt",
    "SidecarSpec",
    "SidecarTransport",
    "StudioProviderPlugin",
    "assert_analytics_provider_plugin_conforms",
    "assert_publisher_plugin_conforms",
    "assert_studio_provider_plugin_conforms",
    "canonical_json",
    "sign_webhook_payload",
    "validate_safe_url",
    "validate_safe_webhook_url",
    "verify_webhook_signature",
]
