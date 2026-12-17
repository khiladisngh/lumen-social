from __future__ import annotations

from collections.abc import Callable, Iterable
from importlib.metadata import entry_points
from typing import Any, Protocol

from lumen_social.sdk.manifest import (
    PluginConformanceError,
    PluginError,
    PluginKind,
    PluginManifest,
)
from lumen_social.sdk.protocols import PROTOCOL_BY_KIND

DEFAULT_ENTRY_POINT_GROUP = "lumen_social.plugins"


class EntryPointLike(Protocol):
    """Minimal structural interface compatible with importlib.metadata.EntryPoint."""

    name: str

    def load(self) -> Any: ...


class PluginRegistry:
    """Thread-neutral in-memory registry validating discovered plugins against Protocols."""

    def __init__(self) -> None:
        self._plugins: dict[tuple[PluginKind, str], Any] = {}
        self._manifests: dict[tuple[PluginKind, str], PluginManifest] = {}

    def register(self, plugin: object) -> PluginManifest:
        manifest = getattr(plugin, "manifest", None)
        if not isinstance(manifest, PluginManifest):
            raise PluginConformanceError(
                f"Plugin {plugin!r} must expose a PluginManifest on .manifest"
            )

        expected_protocol = PROTOCOL_BY_KIND[manifest.kind]
        if not isinstance(plugin, expected_protocol):
            raise PluginConformanceError(
                f"Plugin {manifest.plugin_id!r} ({manifest.kind.value}) does not satisfy "
                f"{expected_protocol.__name__}"
            )

        key = (manifest.kind, manifest.plugin_id)
        if key in self._plugins:
            raise PluginError(
                f"Duplicate plugin registration for {manifest.kind.value}:{manifest.plugin_id}"
            )

        self._plugins[key] = plugin
        self._manifests[key] = manifest
        return manifest

    def get(self, kind: PluginKind, plugin_id: str) -> Any:
        key = (kind, plugin_id)
        if key not in self._plugins:
            raise PluginError(f"Plugin not registered: {kind.value}:{plugin_id}")
        return self._plugins[key]

    def list_by_kind(self, kind: PluginKind) -> list[PluginManifest]:
        return sorted(
            (m for (k, _), m in self._manifests.items() if k == kind),
            key=lambda m: m.plugin_id,
        )

    def list_all(self) -> list[PluginManifest]:
        return sorted(
            self._manifests.values(),
            key=lambda m: (m.kind.value, m.plugin_id),
        )

    @classmethod
    def discover(
        cls,
        *,
        group: str = DEFAULT_ENTRY_POINT_GROUP,
        entry_points_provider: Callable[[], Iterable[EntryPointLike]] | None = None,
    ) -> PluginRegistry:
        registry = cls()
        discovered = (
            entry_points_provider()
            if entry_points_provider is not None
            else entry_points(group=group)
        )
        for ep in discovered:
            loaded = ep.load()
            if isinstance(loaded, type) or (
                callable(loaded)
                and not isinstance(getattr(loaded, "manifest", None), PluginManifest)
            ):
                plugin = loaded()
            else:
                plugin = loaded
            registry.register(plugin)
        return registry
