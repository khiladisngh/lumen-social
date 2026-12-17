from __future__ import annotations

import ast
import re
import sys
from collections.abc import Iterable, Iterator
from pathlib import Path

from lumen_social.domain.types import AI_ATTRIBUTION_RE
from lumen_social.sdk import PluginKind, PluginRegistry

REPO_ROOT = Path(__file__).resolve().parents[2]
CORE_DIR = REPO_ROOT / "src" / "lumen_social"
PLUGINS_DIR = REPO_ROOT / "plugins"

EXPECTED_PLUGIN_PACKAGES = frozenset(
    {
        "lumen_provider_studio",
        "lumen_pub_postsyncer",
        "lumen_pub_direct",
    }
)
EXPECTED_ENTRY_POINTS = [
    (PluginKind.PUBLISHER, "direct-facebook"),
    (PluginKind.PUBLISHER, "direct-instagram"),
    (PluginKind.PUBLISHER, "direct-threads"),
    (PluginKind.PUBLISHER, "direct-youtube"),
    (PluginKind.PUBLISHER, "postsyncer"),
    (PluginKind.STUDIO_PROVIDER, "lumen-studio"),
]

PLUGIN_ALLOWED_CORE = ("lumen_social.domain", "lumen_social.sdk")
PLUGIN_ALLOWED_THIRD_PARTY = frozenset({"httpx", "pydantic"})
FORBIDDEN_PLUGIN_ROOTS = frozenset(
    {
        "alembic",
        "boto3",
        "botocore",
        "cryptography",
        "fastapi",
        "fastmcp",
        "jwt",
        "lumen_node",
        "lumen_studio",
        "psycopg",
        "sqlalchemy",
        "structlog",
        "typer",
        "uvicorn",
    }
)
FORBIDDEN_CORE_EXTERNAL = frozenset({"lumen_studio", "lumen_node"})

# Host-specific leaks forbidden in public repos: Tailscale/CGNAT 100.64.0.0/10 (covers 100.112.*),
# Windows D:\ workspace paths, and C:\Users home paths.
_HOST_LEAK_RE = re.compile(
    r"\b100\.(?:6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.\d{1,3}\.\d{1,3}\b|\bD:\\|\bC:\\Users",
    re.IGNORECASE,
)
_PRESIGNED_URL_RE = re.compile(
    r"https?://[^\s'\"<>]*[?&](?:X-Amz-Signature|X-Amz-Credential|AWSAccessKeyId)=",
    re.IGNORECASE,
)
_SECRET_LITERAL_RE = re.compile(
    r"(?:"
    r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"
    r"|\bsk-[A-Za-z0-9]{20,}\b"
    r"|\bAIza[0-9A-Za-z_-]{35}\b"
    r"|\bghp_[A-Za-z0-9]{36}\b"
    r"|\bgAAAAAB[A-Za-z0-9_-]{30,}"
    r")"
)

_HYGIENE_SUFFIXES = frozenset({".py", ".toml", ".json", ".md", ".yaml", ".yml", ".ini", ".mako"})
_TRACKED_CONFIG_FILES = (
    ".env.example",
    "AGENTS.md",
    "Dockerfile",
    "README.md",
    "alembic.ini",
    "compose.yaml",
    "pyproject.toml",
    "tach.toml",
)
_ATTRIBUTION_REGEX_FILE = "src/lumen_social/domain/types.py"
# Engineering boundary docs explicitly name prohibited upstream media tools; keep scoped and
# assert every exempt token still occurs so stale exemptions fail immediately.
_SCOPED_ATTRIBUTION_ALLOWLIST: dict[str, frozenset[str]] = {
    "AGENTS.md": frozenset({"google flow"}),
}


def _py_files(root: Path) -> list[Path]:
    return sorted(p for p in root.rglob("*.py") if "__pycache__" not in p.parts)


def _rel(path: Path) -> str:
    return path.relative_to(REPO_ROOT).as_posix()


def _imports(py_file: Path) -> Iterator[tuple[int, str]]:
    """Yield (line, dotted target) for absolute imports; `from a import b` yields `a.b`."""
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                yield node.lineno, alias.name
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            for alias in node.names:
                yield node.lineno, f"{node.module}.{alias.name}"


def _under(module: str, roots: Iterable[str]) -> bool:
    return any(module == root or module.startswith(f"{root}.") for root in roots)


def _plugin_packages() -> dict[str, Path]:
    """Dynamically map every concrete plugin import package under `plugins/*/src/*` to its dir."""
    return {
        init.parent.name: init.parent for init in sorted(PLUGINS_DIR.glob("*/src/*/__init__.py"))
    }


def _attribution_regex_lines(text: str) -> set[int]:
    """Line numbers of the `AI_ATTRIBUTION_RE = re.compile(...)` definition block."""
    lines = text.splitlines()
    start = next(i for i, line in enumerate(lines, 1) if line.startswith("AI_ATTRIBUTION_RE ="))
    end = next(i for i, line in enumerate(lines, 1) if i > start and line.startswith(")"))
    return set(range(start, end + 1))


def _hygiene_scan_paths() -> list[Path]:
    paths: set[Path] = set()
    for root in (REPO_ROOT / "src", PLUGINS_DIR, REPO_ROOT / "migrations", REPO_ROOT / ".github"):
        if not root.exists():
            continue
        for candidate in root.rglob("*"):
            if (
                candidate.is_file()
                and "__pycache__" not in candidate.parts
                and candidate.suffix in _HYGIENE_SUFFIXES
            ):
                paths.add(candidate)
    for rel in _TRACKED_CONFIG_FILES:
        cfg = REPO_ROOT / rel
        if cfg.is_file():
            paths.add(cfg)
    return sorted(paths)


def test_plugin_packages_and_entry_points_are_discovered_dynamically() -> None:
    packages = _plugin_packages()
    assert set(packages.keys()) == EXPECTED_PLUGIN_PACKAGES
    assert all(_py_files(src_dir) for src_dir in packages.values())

    registry = PluginRegistry.discover()
    discovered = [(m.kind, m.plugin_id) for m in registry.list_all()]
    assert discovered == EXPECTED_ENTRY_POINTS


def test_core_never_imports_concrete_plugins_or_lumen_studio() -> None:
    forbidden_roots = set(_plugin_packages().keys()) | FORBIDDEN_CORE_EXTERNAL
    violations = [
        f"{_rel(py_file)}:{line} imports {module}"
        for py_file in _py_files(CORE_DIR)
        for line, module in _imports(py_file)
        if _under(module, forbidden_roots)
    ]
    assert len(_py_files(CORE_DIR)) > 10
    assert violations == []


def test_plugins_import_only_allowed_core_stdlib_pydantic_and_httpx() -> None:
    packages = _plugin_packages()
    assert len(packages) == len(EXPECTED_PLUGIN_PACKAGES)

    stdlib_roots = set(sys.stdlib_module_names)
    violations: list[str] = []

    for own_package, src_dir in packages.items():
        foreign_plugins = set(packages.keys()) - {own_package}
        forbidden_explicit = FORBIDDEN_PLUGIN_ROOTS | foreign_plugins
        allowed_roots = stdlib_roots | PLUGIN_ALLOWED_THIRD_PARTY | {own_package}

        for py_file in _py_files(src_dir):
            for line, module in _imports(py_file):
                top = module.split(".", 1)[0]
                if _under(module, forbidden_explicit):
                    violations.append(f"{_rel(py_file)}:{line} forbidden import {module}")
                    continue
                if _under(module, ("lumen_social",)):
                    if not _under(module, PLUGIN_ALLOWED_CORE):
                        violations.append(
                            f"{_rel(py_file)}:{line} core layer leak {module} "
                            "(only lumen_social.domain and lumen_social.sdk allowed)"
                        )
                    continue
                if top not in allowed_roots:
                    violations.append(f"{_rel(py_file)}:{line} unapproved external import {module}")

    assert violations == []


def test_repo_hygiene_has_no_host_leaks_presigned_urls_secrets_or_ai_attribution() -> None:
    assert (REPO_ROOT / _ATTRIBUTION_REGEX_FILE).is_file(), (
        f"Missing attribution regex file: {_ATTRIBUTION_REGEX_FILE}"
    )
    for exempt_rel in _SCOPED_ATTRIBUTION_ALLOWLIST:
        assert (REPO_ROOT / exempt_rel).is_file(), f"Stale hygiene allowlist file: {exempt_rel}"

    scanned = _hygiene_scan_paths()
    assert len(scanned) > 30

    violations: list[str] = []
    matched_exempt_tokens: dict[str, set[str]] = {
        rel: set() for rel in _SCOPED_ATTRIBUTION_ALLOWLIST
    }
    saw_regex_definition = False

    for path in scanned:
        rel = _rel(path)
        text = path.read_text(encoding="utf-8")
        if rel == _ATTRIBUTION_REGEX_FILE:
            regex_lines = _attribution_regex_lines(text)
            assert len(regex_lines) >= 2, "AI_ATTRIBUTION_RE definition block missing or empty"
            saw_regex_definition = True
        else:
            regex_lines = set()

        allowed_tokens = _SCOPED_ATTRIBUTION_ALLOWLIST.get(rel, frozenset())
        for lineno, line in enumerate(text.splitlines(), 1):
            for match in _HOST_LEAK_RE.findall(line):
                violations.append(f"{rel}:{lineno} host leak {match!r}")
            for match in _PRESIGNED_URL_RE.findall(line):
                violations.append(f"{rel}:{lineno} presigned URL leak {match!r}")
            for match in _SECRET_LITERAL_RE.findall(line):
                violations.append(f"{rel}:{lineno} secret literal leak {match[:12]!r}...")

            if lineno in regex_lines:
                continue
            for attr_match in AI_ATTRIBUTION_RE.finditer(line):
                token = attr_match.group(0).lower()
                if token in allowed_tokens:
                    matched_exempt_tokens[rel].add(token)
                else:
                    violations.append(f"{rel}:{lineno} AI attribution {attr_match.group(0)!r}")

    assert saw_regex_definition is True
    for rel, expected_tokens in _SCOPED_ATTRIBUTION_ALLOWLIST.items():
        stale = expected_tokens - matched_exempt_tokens[rel]
        assert not stale, f"Stale AI attribution allowlist token(s) in {rel}: {sorted(stale)}"
    assert violations == []
