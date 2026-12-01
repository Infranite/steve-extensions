#!/usr/bin/env python3
"""The library's index (`steve-store.json`, format v2), release planning, linting, and archives.

A plugin is a directory `plugins/<id>/` with

- `plugin.json`: its static metadata (id, kind, platform, platform_name, identities, name, summary,
  capabilities, homepage, revoke_hint, protocol, min_hub, entry, config, companion; no version,
  latest, versions, released_at, changelog, or artifacts, all of which are produced at release
  time), and
- `package.sh`: builds it for `$TARGET` with `$VERSION` / `$STEVE_PLUGIN_VERSION` and puts the
  archive's files under `$STAGE`.

    store.py check                      manifests, Cargo placeholders, and the index are valid
    store.py lint [options]             validate Conventional Commits titles/commits and trailers
    store.py plan [--ref R] [--github] [--out FILE]
                                        compute plugins to release, next SemVer, and changelogs
    store.py package <id> --target T --out DIR [--version V]
                                        build DIR/<id>-<version>-<T>.tar.gz
    store.py index <id> --version V --dist DIR --base URL [--changelog-file FILE] [--released-at MS]
                                        update steve-store.json (format v2) for a released plugin
    store.py local DIR                  build a directory library (format v2) for this machine

Needs Python 3.9 and nothing else; `package.sh` needs what the plugin builds with.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import textwrap
import time
import unicodedata
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parent.parent
INDEX = ROOT / "steve-store.json"
PLUGINS = ROOT / "plugins"

# Store index format version (v2; matches Hub `plugins/index.rs::STORE_FORMAT`).
STORE_FORMAT = 2

# The targets Steve itself is released for; executable releases publish an archive for each.
TARGETS = ["aarch64-apple-darwin", "x86_64-unknown-linux-gnu"]
ANY_TARGET = "any"

# Validation limits — kept 1:1 with `hub-rs/crates/steve-hub/src/plugins/index.rs`.
MAX_INDEX_BYTES = 1024 * 1024
MAX_PLUGINS = 200
MAX_VERSIONS = 5
MAX_FIELDS = 20
MAX_CAPABILITIES = 64
MAX_CAP_ID_BYTES = 64
MAX_CHANGELOG_BYTES = 2000
MAX_REVOKE_HINT_BYTES = 256
MAX_COMPANION_ARGS = 16
MAX_COMPANION_ARG_BYTES = 256
MAX_SOCKET_NAME_BYTES = 80
MAX_HEALTH_PATH_BYTES = 128
MAX_ARCHIVE_BYTES = 256 * 1024 * 1024
MAX_URL_BYTES = 1000
MAX_TARGET_BYTES = 80

ID = re.compile(r"^[a-z0-9][a-z0-9_-]{0,39}\Z")
CAP_ID = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}\Z")
SOCKET_NAME = re.compile(r"^[A-Za-z0-9_-][A-Za-z0-9._-]{0,79}\Z")
SEMVER = re.compile(
    r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)"
    r"(?:-([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?"
    r"(?:\+([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?\Z"
)
RELEASE_SEMVER = re.compile(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)\Z")
DEV_CARGO_VERSION = "0.0.0-dev"

KINDS = {"provider": {1, 2}, "driver": {1}, "theme": {1}}
EXECUTABLE_KINDS = ("provider", "driver")
IDENTITIES = ("self", "bot")
CAPABILITY_RISKS = ("read", "write", "act_as_user")
COMPANION_SCOPES = ("shared", "per_instance")

PLUGIN_META_KEYS = (
    "id",
    "kind",
    "platform",
    "platform_name",
    "identities",
    "name",
    "summary",
    "capabilities",
    "homepage",
    "revoke_hint",
)
VERSION_MANIFEST_KEYS = (
    "protocol",
    "min_hub",
    "entry",
    "config",
    "companion",
)
MANIFEST_KEYS = PLUGIN_META_KEYS + VERSION_MANIFEST_KEYS
VERSION_ENTRY_KEYS = (
    "version",
    "released_at",
    "protocol",
    "min_hub",
    "entry",
    "changelog",
    "config",
    "companion",
    "artifacts",
)
PLUGIN_INDEX_KEYS = PLUGIN_META_KEYS + ("latest", "versions")
RELEASE_TIME_KEYS = ("version", "latest", "versions", "released_at", "changelog", "artifacts")

ALLOWED_TYPES = ("feat", "fix", "perf", "refactor", "docs", "test", "build", "ci", "chore", "revert")
HEADER_RE = re.compile(
    r"^(?P<type>feat|fix|perf|refactor|docs|test|build|ci|chore|revert)"
    r"(?:\((?P<scope>[A-Za-z0-9][A-Za-z0-9._/-]*)\))?"
    r"(?P<breaking>!)?"
    r": (?P<desc>\S.*)$"
)
PR_MERGE_RE = re.compile(r"^Merge pull request #(\d+) from \S+")
SQUASH_PR_RE = re.compile(r"^(.*?)\s*\(#([1-9]\d*)\)$")
UPGRADE_RE = re.compile(r"^Upgrade:\s*(.*)$")
BREAKING_RE = re.compile(r"^BREAKING[ -]CHANGE:\s*(.*)$")
TRAILER_STOP_RE = re.compile(
    r"^(?:#{1,6}\s|---|===|```|~~~|Upgrade:|BREAKING[ -]CHANGE:"
    r"|[A-Za-z][A-Za-z0-9-]*:\s|(?i:Closes|Fixes|Resolves|Refs)\s+#\d+)"
)
FENCE_RE = re.compile(r"^\s*(`{3,}|~{3,})")
RELEASE_NOTE_HEADING_RE = re.compile(r"^##\s+Release notes?\s*$", re.I)
NEXT_HEADING_RE = re.compile(r"^#{1,6}\s+")
HORIZONTAL_RULE_RE = re.compile(r"^\s*-{3,}\s*$")
HTML_COMMENT_RE = re.compile(r"<!--.*?-->", re.S)


class Wrong(Exception):
    pass


@dataclass(frozen=True)
class ParsedHeader:
    commit_type: str
    scope: str | None
    breaking: bool
    description: str


@dataclass(frozen=True)
class ChangeEntry:
    sha: str
    pr_number: int | None
    raw_title: str
    commit_type: str | None
    scope: str | None
    breaking: bool
    description: str
    upgrades: tuple[str, ...]
    breaking_notes: tuple[str, ...]
    release_note: str | None = None


def is_int(v) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def has_control_char(s: str) -> bool:
    return any(unicodedata.category(c) == "Cc" for c in s)


def text_ok(v, limit: int) -> bool:
    def one(s) -> bool:
        return isinstance(s, str) and bool(s.strip()) and len(s.encode("utf-8")) <= limit

    if isinstance(v, dict):
        return 0 < len(v) <= 20 and all(isinstance(k, str) and one(s) for k, s in v.items())
    return one(v)


def id_ok(s) -> bool:
    return isinstance(s, str) and bool(ID.match(s))


def cap_id_ok(s) -> bool:
    return (
        isinstance(s, str)
        and len(s.encode("utf-8")) <= MAX_CAP_ID_BYTES
        and bool(CAP_ID.match(s))
        and not s.endswith(".")
        and ".." not in s
    )


def path_ok(s) -> bool:
    return (
        isinstance(s, str)
        and 0 < len(s.encode("utf-8")) <= 200
        and not s.startswith("/")
        and all(part not in ("", ".", "..") for part in s.split("/"))
    )


def socket_name_ok(s) -> bool:
    return isinstance(s, str) and len(s.encode("utf-8")) <= MAX_SOCKET_NAME_BYTES and bool(SOCKET_NAME.match(s))


def health_path_ok(s) -> bool:
    return (
        isinstance(s, str)
        and s.startswith("/")
        and len(s.encode("utf-8")) <= MAX_HEALTH_PATH_BYTES
        and not has_control_char(s)
        and not any(c.isspace() for c in s)
    )


def semver_ok(s) -> bool:
    if not isinstance(s, str):
        return False
    m = SEMVER.match(s)
    if not m:
        return False
    pre = m.group(4)
    if pre:
        for ident in pre.split("."):
            if ident.isdigit() and len(ident) > 1 and ident.startswith("0"):
                return False
    return True


def semver_key(s: str) -> tuple:
    """Sort key following SemVer 2.0.0 precedence (higher key = newer version)."""
    m = SEMVER.match(s)
    if not m:
        return (0, 0, 0, 0, ())
    major, minor, patch = int(m.group(1)), int(m.group(2)), int(m.group(3))
    pre = m.group(4)
    if pre is None:
        return (major, minor, patch, 1, ())
    parts = tuple((0, int(p)) if p.isdigit() else (1, p) for p in pre.split("."))
    return (major, minor, patch, 0, parts)


def parse_release_version(text: str) -> tuple[int, int, int] | None:
    m = RELEASE_SEMVER.match(text)
    if not m:
        return None
    return (int(m.group(1)), int(m.group(2)), int(m.group(3)))


def format_version(ver: tuple[int, int, int]) -> str:
    return f"{ver[0]}.{ver[1]}.{ver[2]}"


def now_ms() -> int:
    return int(time.time() * 1000)


def check_fields(fields, where: str) -> None:
    def need(ok: bool, what: str) -> None:
        if not ok:
            raise Wrong(f"{where}: {what}")

    need(isinstance(fields, list) and len(fields) <= MAX_FIELDS, f"config is a list of at most {MAX_FIELDS} settings")
    seen: set[str] = set()
    allowed_keys = {"key", "label", "hint", "secret", "required"}
    for f in fields:
        need(isinstance(f, dict) and id_ok(f.get("key")), "a setting's key is like an id")
        extra = sorted(set(f) - allowed_keys)
        need(not extra, f"setting {f['key']}: unexpected field(s) {', '.join(extra)}")
        need(f["key"] not in seen, f"setting {f['key']} twice")
        seen.add(f["key"])
        need(text_ok(f.get("label"), 100), f"setting {f['key']}: label")
        need("hint" not in f or f["hint"] is None or text_ok(f["hint"], 300), f"setting {f['key']}: hint")
        need(
            all(isinstance(f.get(k, False), bool) for k in ("secret", "required")),
            f"setting {f['key']}: secret and required are true or false",
        )


def check_companion(comp, kind: str, where: str) -> None:
    def need(ok: bool, what: str) -> None:
        if not ok:
            raise Wrong(f"{where}: {what}")

    need(kind != "theme", "a theme plugin cannot declare a companion daemon")
    need(isinstance(comp, dict), "companion must be an object")
    extra = sorted(set(comp) - {"id", "entry", "args", "scope", "health", "config"})
    need(not extra, f"companion has unexpected field(s): {', '.join(extra)}")
    need(id_ok(comp.get("id")), "companion id is invalid")
    need(path_ok(comp.get("entry")), "companion entry is a path inside the archive")
    args = comp.get("args", [])
    need(isinstance(args, list) and len(args) <= MAX_COMPANION_ARGS, f"companion args accepts at most {MAX_COMPANION_ARGS} items")
    for arg in args:
        need(
            isinstance(arg, str) and len(arg.encode("utf-8")) <= MAX_COMPANION_ARG_BYTES and not has_control_char(arg),
            "companion args must be strings without control characters",
        )
    scope = comp.get("scope", "shared")
    need(scope in COMPANION_SCOPES, f"companion scope must be one of {list(COMPANION_SCOPES)}")
    health = comp.get("health")
    need(isinstance(health, dict), "companion health must be an object")
    hkind = health.get("kind")
    if hkind == "unix_socket":
        hextra = sorted(set(health) - {"kind", "socket"})
        need(not hextra, f"companion health has unexpected field(s): {', '.join(hextra)}")
        sock = health.get("socket", "companion.sock")
        need(socket_name_ok(sock), "companion unix socket name is invalid")
    elif hkind == "http":
        hextra = sorted(set(health) - {"kind", "path"})
        need(not hextra, f"companion health has unexpected field(s): {', '.join(hextra)}")
        need(health_path_ok(health.get("path")), "companion http health path must start with '/'")
    else:
        need(False, "companion health kind must be 'unix_socket' or 'http'")
    if "config" in comp:
        check_fields(comp["config"], f"{where} (companion)")


def check_plugin_meta(m: dict, where: str) -> str:
    def need(ok: bool, what: str) -> None:
        if not ok:
            raise Wrong(f"{where}: {what}")

    need(isinstance(m, dict), "not an object")
    need(id_ok(m.get("id")), "id is a lowercase letter or digit, then a-z 0-9 - _ (40 at most)")
    need(text_ok(m.get("name"), 100), "name is a string or a map from language to string")
    need(text_ok(m.get("summary"), 500), "summary is a string or a map from language to string")
    kind = m.get("kind")
    need(isinstance(kind, str) and kind in KINDS, f"kind is one of {sorted(KINDS)}")

    platform = m.get("platform")
    identities = m.get("identities")
    if kind == "provider":
        need(id_ok(platform), "a provider plugin requires a valid platform id")
        need(isinstance(identities, list) and len(identities) > 0, "a provider plugin must declare at least one identity")
    else:
        need(platform is None or id_ok(platform), "platform id is invalid")
        need(identities is None or isinstance(identities, list), "identities must be a list")

    if identities is not None:
        seen_idents: set[str] = set()
        for ident in identities:
            need(isinstance(ident, str) and ident in IDENTITIES, f"identity must be one of {list(IDENTITIES)}")
            need(ident not in seen_idents, f"duplicate identity {ident!r}")
            seen_idents.add(ident)

    if "platform_name" in m and m["platform_name"] is not None:
        need(text_ok(m["platform_name"], 100), "platform_name is a string or a map from language to string")

    caps = m.get("capabilities", [])
    need(isinstance(caps, list) and len(caps) <= MAX_CAPABILITIES, f"capabilities accepts at most {MAX_CAPABILITIES} items")
    seen_caps: set[str] = set()
    for cap in caps:
        need(isinstance(cap, dict), "each capability must be an object")
        cextra = sorted(set(cap) - {"id", "risk", "label"})
        need(not cextra, f"capability has unexpected field(s): {', '.join(cextra)}")
        cid = cap.get("id")
        need(cap_id_ok(cid) and cid not in seen_caps, f"invalid or duplicate capability {cid!r}")
        seen_caps.add(cid)
        risk = cap.get("risk", "read")
        need(risk in CAPABILITY_RISKS, f"capability {cid!r}: risk must be one of {list(CAPABILITY_RISKS)}")
        if "label" in cap and cap["label"] is not None:
            need(text_ok(cap["label"], 100), f"capability {cid!r}: label is invalid")

    home = m.get("homepage")
    need(
        home is None or (isinstance(home, str) and home.startswith("https://") and len(home.encode("utf-8")) <= 500),
        "homepage is https:// (at most 500 bytes)",
    )

    revoke_hint = m.get("revoke_hint")
    if revoke_hint is not None:
        need(isinstance(revoke_hint, str), "revoke_hint must be a string")
        trimmed = revoke_hint.strip()
        need(
            bool(trimmed)
            and len(trimmed.encode("utf-8")) <= MAX_REVOKE_HINT_BYTES
            and not has_control_char(trimmed),
            f"revoke_hint must be non-empty single-line text up to {MAX_REVOKE_HINT_BYTES} bytes",
        )
    return kind


def check_version_fields(
    v: dict,
    kind: str,
    where: str,
    *,
    require_release_fields: bool,
    allow_relative_artifacts: bool = False,
) -> None:
    def need(ok: bool, what: str) -> None:
        if not ok:
            raise Wrong(f"{where}: {what}")

    need(isinstance(v, dict), "version entry must be an object")
    if require_release_fields:
        extra = sorted(set(v) - set(VERSION_ENTRY_KEYS))
        need(not extra, f"unexpected version field(s): {', '.join(extra)}")
        need(semver_ok(v.get("version")), "version is not a semantic version")
        if "released_at" in v and v["released_at"] is not None:
            need(is_int(v["released_at"]) and v["released_at"] >= 0, "released_at must be a non-negative integer epoch ms")
        if "changelog" in v and v["changelog"] is not None:
            need(
                text_ok(v["changelog"], MAX_CHANGELOG_BYTES),
                f"changelog is a non-empty string (at most {MAX_CHANGELOG_BYTES} bytes) or language map",
            )

    protocol = v.get("protocol")
    need(
        is_int(protocol) and protocol in KINDS[kind],
        f"protocol of a {kind} plugin is one of {sorted(KINDS[kind])}",
    )
    if "min_hub" in v and v["min_hub"] is not None:
        need(semver_ok(v["min_hub"]), "min_hub is not a semantic version")
    need(path_ok(v.get("entry")), "entry is a path inside the archive")
    if "config" in v:
        check_fields(v["config"], where)
    if "companion" in v and v["companion"] is not None:
        check_companion(v["companion"], kind, where)

    if require_release_fields:
        artifacts = v.get("artifacts")
        need(isinstance(artifacts, dict) and bool(artifacts), "has no artifacts")
        for target, a in artifacts.items():
            need(isinstance(target, str) and 0 < len(target.encode("utf-8")) <= MAX_TARGET_BYTES, "an artifact without a target")
            need(isinstance(a, dict), f"artifact for {target} must be an object")
            aextra = sorted(set(a) - {"url", "sha256", "size_bytes"})
            need(not aextra, f"artifact for {target} has unexpected field(s): {', '.join(aextra)}")
            url = a.get("url")
            need(isinstance(url, str) and 0 < len(url.encode("utf-8")) <= MAX_URL_BYTES, f"artifact for {target} needs a url")
            if allow_relative_artifacts:
                need(path_ok(url), f"local artifact for {target} must be a relative path")
            else:
                need(url.startswith("https://"), f"artifact for {target} needs an https:// url")
            need(
                isinstance(a.get("sha256"), str) and bool(re.fullmatch(r"[0-9a-fA-F]{64}", a["sha256"])),
                f"artifact for {target} needs a 64-hex sha256",
            )
            if "size_bytes" in a and a["size_bytes"] is not None:
                sz = a["size_bytes"]
                need(
                    is_int(sz) and 1 <= sz <= MAX_ARCHIVE_BYTES,
                    f"artifact size_bytes for {target} must be between 1 and {MAX_ARCHIVE_BYTES}",
                )


def cargo_toml_for(plugin: str) -> Path | None:
    direct = PLUGINS / plugin / "Cargo.toml"
    return direct if direct.is_file() else None


def cargo_package_version(cargo: Path) -> str | None:
    in_package = False
    for raw_line in cargo.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if line.startswith("["):
            in_package = line == "[package]"
            continue
        if in_package:
            m = re.match(r'^version\s*=\s*"([^"]+)"', line)
            if m:
                return m.group(1)
    return None


def manifest(plugin: str) -> dict:
    path = PLUGINS / plugin / "plugin.json"
    if not path.is_file():
        raise Wrong(f"no plugins/{plugin}/plugin.json")
    try:
        m = json.loads(path.read_text(encoding="utf-8"))
    except ValueError as e:
        raise Wrong(f"plugins/{plugin}/plugin.json: {e}") from None
    if not isinstance(m, dict):
        raise Wrong(f"plugins/{plugin}/plugin.json: not an object")
    if "version" in m or "latest" in m or "versions" in m:
        raise Wrong(
            f"plugins/{plugin}/plugin.json: version is derived from Conventional Commits at release time; "
            "remove version/latest/versions from plugin.json"
        )
    if "contract" in m:
        raise Wrong(f"plugins/{plugin}/plugin.json: 'contract' was replaced by 'protocol' in store format v2")
    extra = sorted(set(m) - set(MANIFEST_KEYS))
    if extra:
        raise Wrong(
            f"plugins/{plugin}/plugin.json: {', '.join(extra)} is not part of a manifest "
            "(version, released_at, changelog and artifacts are written by a release)"
        )
    where = f"plugins/{plugin}/plugin.json"
    kind = check_plugin_meta(m, where)
    check_version_fields(m, kind, where, require_release_fields=False)
    if m["id"] != plugin:
        raise Wrong(f"plugins/{plugin}/plugin.json: id is {m['id']!r}, the directory is {plugin!r}")
    cargo = cargo_toml_for(plugin)
    if cargo is not None:
        found = cargo_package_version(cargo)
        if found != DEV_CARGO_VERSION:
            rel = cargo.relative_to(ROOT).as_posix()
            raise Wrong(
                f"plugins/{plugin}: {rel} says version {found!r}; keep {DEV_CARGO_VERSION!r} "
                "(release version is injected via STEVE_PLUGIN_VERSION)"
            )
    return m


def plugin_ids() -> list[str]:
    if not PLUGINS.is_dir():
        return []
    return sorted(p.name for p in PLUGINS.iterdir() if p.is_dir() and not p.name.startswith("."))


def read_index(path: Path = INDEX) -> dict:
    try:
        raw = path.read_bytes()
    except OSError as e:
        raise Wrong(f"{path.name}: {e}") from None
    if len(raw) > MAX_INDEX_BYTES:
        raise Wrong(f"{path.name}: index is larger than {MAX_INDEX_BYTES} bytes")
    try:
        index = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as e:
        raise Wrong(f"{path.name}: {e}") from None
    if not isinstance(index, dict):
        raise Wrong(f"{path.name}: not a JSON object")
    if index.get("store") != STORE_FORMAT or not text_ok(index.get("name"), 100) or not isinstance(index.get("plugins"), list):
        raise Wrong(f'{path.name}: needs "store": {STORE_FORMAT}, a name and a list of plugins')
    if "updated_at" in index and index["updated_at"] is not None:
        if not (is_int(index["updated_at"]) and index["updated_at"] >= 0):
            raise Wrong(f"{path.name}: updated_at must be a non-negative integer epoch ms")
    extra = sorted(set(index) - {"store", "name", "updated_at", "plugins"})
    if extra:
        raise Wrong(f"{path.name}: unexpected top-level field(s): {', '.join(extra)}")
    return index


def write_index(index: dict, to: Path = INDEX) -> None:
    encoded = (json.dumps(index, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
    if len(encoded) > MAX_INDEX_BYTES:
        raise Wrong(f"{to.name}: index exceeds {MAX_INDEX_BYTES} bytes")
    to.write_bytes(encoded)


def released(index: dict, plugin: str) -> dict | None:
    return next((p for p in index["plugins"] if p.get("id") == plugin), None)


def released_version(entry: dict | None) -> str | None:
    if not isinstance(entry, dict):
        return None
    latest = entry.get("latest")
    if isinstance(latest, str):
        return latest
    legacy = entry.get("version")
    return legacy if isinstance(legacy, str) else None


def check_index(index: dict, *, known_plugin_ids: list[str] | None = None, allow_relative_artifacts: bool = False) -> None:
    if len(index["plugins"]) > MAX_PLUGINS:
        raise Wrong(f"steve-store.json lists more than {MAX_PLUGINS} plugins")
    seen: set[str] = set()
    for entry in index["plugins"]:
        where = f"steve-store.json: {entry.get('id')!r}" if isinstance(entry, dict) else "steve-store.json"
        if not isinstance(entry, dict):
            raise Wrong(f"{where}: plugin entry must be an object")
        extra = sorted(set(entry) - set(PLUGIN_INDEX_KEYS))
        if extra:
            raise Wrong(f"{where}: unexpected field(s): {', '.join(extra)}")
        kind = check_plugin_meta(entry, where)
        if entry["id"] in seen:
            raise Wrong(f"{where} is listed twice")
        seen.add(entry["id"])
        if known_plugin_ids is not None and entry["id"] not in known_plugin_ids:
            raise Wrong(f"{where} has no directory under plugins/")
        latest = entry.get("latest")
        if not semver_ok(latest):
            raise Wrong(f"{where}: latest is not a semantic version")
        versions = entry.get("versions")
        if not isinstance(versions, list) or not (1 <= len(versions) <= MAX_VERSIONS):
            raise Wrong(f"{where}: must list between 1 and {MAX_VERSIONS} versions")
        seen_versions: set[str] = set()
        for v in versions:
            v_label = v.get("version") if isinstance(v, dict) else None
            check_version_fields(
                v,
                kind,
                f"{where}@{v_label!r}",
                require_release_fields=True,
                allow_relative_artifacts=allow_relative_artifacts,
            )
            if v["version"] in seen_versions:
                raise Wrong(f"{where}: version {v['version']!r} listed twice")
            seen_versions.add(v["version"])
        if latest not in seen_versions:
            raise Wrong(f"{where}: latest {latest!r} is not present in versions")


def check() -> None:
    index = read_index()
    ids = plugin_ids()
    for plugin in ids:
        manifest(plugin)
        if not (PLUGINS / plugin / "package.sh").is_file():
            raise Wrong(f"no plugins/{plugin}/package.sh")
    check_index(index, known_plugin_ids=ids, allow_relative_artifacts=False)
    print(f"{len(ids)} plugin(s), {len(index['plugins'])} released")


# ---------------------------------------------------------------------------
# Conventional Commits parsing, trailer extraction, and linting
# ---------------------------------------------------------------------------


def parse_header(title: str) -> ParsedHeader | None:
    line = title.strip()
    if "\n" in line or "\r" in line:
        return None
    m = HEADER_RE.match(line)
    if not m:
        return None
    return ParsedHeader(
        commit_type=m.group("type"),
        scope=m.group("scope"),
        breaking=bool(m.group("breaking")),
        description=m.group("desc").strip(),
    )


def format_header_error(title: str, label: str) -> str:
    allowed = "|".join(ALLOWED_TYPES)
    return (
        f"{label} {title!r} does not match Conventional Commits: "
        f"`type[(scope)][!]: imperative summary` (type in {allowed})"
    )


def _fence_toggle(line: str, active_fence: tuple[str, int] | None) -> tuple[tuple[str, int] | None, bool]:
    m = FENCE_RE.match(line)
    if not m:
        return active_fence, False
    marker = m.group(1)
    if active_fence is None:
        return (marker[0], len(marker)), True
    if marker[0] == active_fence[0] and len(marker) >= active_fence[1] and line.strip() == marker:
        return None, True
    return active_fence, False


def _clean_trailer_value(first: str, continuation: list[str]) -> str:
    head = first.rstrip()
    tail = textwrap.dedent("\n".join(continuation)).strip("\n") if continuation else ""
    if head and tail:
        return f"{head}\n{tail}".strip()
    return (head or tail).strip()


def parse_trailers(text: str, *, validate: bool = False) -> tuple[list[str], list[str]]:
    """Extract `Upgrade:` and `BREAKING CHANGE:` trailers outside fenced code blocks."""
    upgrades: list[str] = []
    breaking: list[str] = []
    if not text:
        return upgrades, breaking
    lines = text.splitlines()
    i, fence = 0, None
    while i < len(lines):
        line = lines[i]
        fence, toggled = _fence_toggle(line, fence)
        if toggled or fence is not None:
            i += 1
            continue
        m_up = UPGRADE_RE.match(line)
        m_br = None if m_up else BREAKING_RE.match(line)
        if not (m_up or m_br):
            i += 1
            continue
        kind = "Upgrade:" if m_up else "BREAKING CHANGE:"
        first = (m_up or m_br).group(1)
        i += 1
        cont: list[str] = []
        while i < len(lines):
            nxt = lines[i]
            if not nxt.strip() or TRAILER_STOP_RE.match(nxt):
                break
            cont.append(nxt.rstrip())
            i += 1
        value = _clean_trailer_value(first, cont)
        if not value:
            if validate:
                raise Wrong(f"empty {kind} trailer; explain the change or remove it")
            continue
        (upgrades if m_up else breaking).append(value)
    return upgrades, breaking


def _strip_html_comments(text: str) -> str:
    """Remove HTML comments outside fenced code blocks."""
    out: list[str] = []
    buf: list[str] = []
    fence: tuple[str, int] | None = None

    def flush() -> None:
        if buf:
            out.extend(HTML_COMMENT_RE.sub("", "\n".join(buf)).split("\n"))
            buf.clear()

    for line in text.splitlines():
        fence, toggled = _fence_toggle(line, fence)
        if toggled or fence is not None:
            flush()
            out.append(line)
        else:
            buf.append(line)
    flush()
    return "\n".join(out)


def extract_release_note(pr_body: str) -> str | None:
    """Return optional `## Release note` section from a PR description.

    Stops at the next Markdown heading or `---` separator outside fenced code blocks,
    strips HTML comments and `Upgrade:` / `BREAKING CHANGE:` trailers outside fences,
    and collapses excess blank lines outside fences.
    """
    if not pr_body:
        return None
    cleaned = _strip_html_comments(pr_body)
    collected: list[str] = []
    in_section, fence = False, None
    for line in cleaned.splitlines():
        fence, toggled = _fence_toggle(line, fence)
        if toggled or fence is not None:
            if in_section:
                collected.append(line)
            continue
        if not in_section:
            if RELEASE_NOTE_HEADING_RE.match(line.strip()):
                in_section = True
            continue
        if NEXT_HEADING_RE.match(line.strip()) or HORIZONTAL_RULE_RE.match(line):
            break
        collected.append(line)
    if not collected:
        return None

    out: list[str] = []
    i, fence, blank_run = 0, None, 0
    while i < len(collected):
        line = collected[i]
        fence, toggled = _fence_toggle(line, fence)
        if toggled or fence is not None:
            out.append(line)
            blank_run = 0
            i += 1
            continue
        if UPGRADE_RE.match(line) or BREAKING_RE.match(line):
            i += 1
            while i < len(collected) and collected[i].strip() and not TRAILER_STOP_RE.match(collected[i]):
                i += 1
            continue
        if not line.strip():
            if blank_run == 0:
                out.append("")
                blank_run = 1
        else:
            out.append(line)
            blank_run = 0
        i += 1

    result = "\n".join(out).strip()
    return result or None


def dedupe_texts(items: list[str]) -> tuple[str, ...]:
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        key = " ".join(item.split())
        if key and key not in seen:
            seen.add(key)
            out.append(item)
    return tuple(out)


def github_get_json(url: str, token: str | None) -> dict | None:
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "steve-extensions-store",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return data if isinstance(data, dict) else None
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise Wrong(f"GitHub API {url} returned HTTP {e.code}") from None
    except (OSError, ValueError, urllib.error.URLError) as e:
        raise Wrong(f"GitHub API {url} failed: {e}") from None


def lint_pr(title: str, body: str = "") -> None:
    if parse_header(title) is None:
        raise Wrong(format_header_error(title, "PR title"))
    parse_trailers(body, validate=True)


def lint_github_event(event_path: Path) -> None:
    try:
        event = json.loads(event_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        raise Wrong(f"cannot read GitHub event {event_path}: {e}") from None
    pr = event.get("pull_request") if isinstance(event, dict) else None
    if not isinstance(pr, dict):
        return
    title = pr.get("title") or ""
    body = pr.get("body") or ""
    token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    repo_slug = os.environ.get("GITHUB_REPOSITORY") or (event.get("repository") or {}).get("full_name")
    number = pr.get("number")
    api_base = os.environ.get("GITHUB_API_URL", "https://api.github.com").rstrip("/")
    if token and repo_slug and isinstance(number, int):
        try:
            live = github_get_json(f"{api_base}/repos/{repo_slug}/pulls/{number}", token)
            if live and isinstance(live.get("title"), str):
                title = live["title"]
                body = live.get("body") or ""
        except Wrong:
            pass
    lint_pr(title, body)


# ---------------------------------------------------------------------------
# Git queries and release planning
# ---------------------------------------------------------------------------


def git(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    r = subprocess.run(
        ["git", "-C", str(ROOT), *args],
        capture_output=True,
        text=True,
        env=dict(os.environ, GIT_TERMINAL_PROMPT="0"),
    )
    if check and r.returncode != 0:
        raise Wrong(f"git {' '.join(args)}: {(r.stderr or r.stdout).strip()[:300]}")
    return r


def in_git_repo() -> bool:
    return git("rev-parse", "--is-inside-work-tree", check=False).returncode == 0


def default_base_ref() -> str:
    r = git("symbolic-ref", "--quiet", "--short", "refs/remotes/origin/HEAD", check=False)
    if r.returncode == 0 and r.stdout.strip():
        return r.stdout.strip()
    for ref in ("refs/remotes/origin/main", "refs/heads/main", "refs/remotes/origin/master", "refs/heads/master"):
        if git("rev-parse", "--verify", "--quiet", ref, check=False).returncode == 0:
            return ref
    raise Wrong("cannot determine base branch; pass --base or --range")


def commit_meta(sha: str) -> tuple[tuple[str, ...], str, str]:
    raw = git("show", "-s", "--format=%P%x00%s%x00%b", sha).stdout
    parts = raw.split("\x00", 2)
    parents = tuple(parts[0].split()) if parts[0] else ()
    subject = parts[1].strip() if len(parts) > 1 else ""
    body = parts[2] if len(parts) > 2 else ""
    return parents, subject, body


def commit_changed_files(sha: str, parents: tuple[str, ...]) -> list[str]:
    if parents:
        raw = git("diff", "--name-only", "-z", parents[0], sha).stdout
    else:
        raw = git("diff-tree", "--no-commit-id", "--name-only", "-r", "--root", "-z", sha).stdout
    return [f for f in raw.split("\x00") if f]


def lint_commits(base: str | None, head: str, range_spec: str | None) -> None:
    if range_spec:
        if ".." not in range_spec or "..." in range_spec:
            raise Wrong(f"--range {range_spec!r}: expected FROM..TO")
        from_ref, to_ref = (s.strip() for s in range_spec.split("..", 1))
        if not from_ref or not to_ref:
            raise Wrong(f"--range {range_spec!r}: expected FROM..TO")
        git("rev-parse", "--verify", f"{from_ref}^{{commit}}")
        head_sha = git("rev-parse", "--verify", f"{to_ref}^{{commit}}").stdout.strip()
        base_ref = from_ref
    else:
        target = base or default_base_ref()
        base_ref = git("merge-base", head, target).stdout.strip()
        head_sha = git("rev-parse", "--verify", f"{head}^{{commit}}").stdout.strip()

    shas = git("rev-list", "--first-parent", "--reverse", f"{base_ref}..{head_sha}").stdout.split()
    errors: list[str] = []
    for sha in shas:
        parents, subject, body = commit_meta(sha)
        if len(parents) >= 2:
            m_pr = PR_MERGE_RE.match(subject)
            if not m_pr:
                continue  # branch sync merge
            pr_num = m_pr.group(1)
            pr_title = next((l.strip() for l in body.splitlines() if l.strip()), "")
            if parse_header(pr_title) is None:
                errors.append(format_header_error(pr_title, f"PR #{pr_num} ({sha[:7]})"))
            try:
                parse_trailers(body, validate=True)
            except Wrong as e:
                errors.append(f"PR #{pr_num} ({sha[:7]}): {e}")
        else:
            m_sq = SQUASH_PR_RE.match(subject)
            clean_subject = m_sq.group(1).strip() if m_sq else subject
            if parse_header(clean_subject) is None:
                errors.append(format_header_error(subject, f"commit {sha[:7]}"))
            try:
                parse_trailers(body, validate=True)
            except Wrong as e:
                errors.append(f"commit {sha[:7]}: {e}")
    if errors:
        raise Wrong("\n".join(errors))


def latest_plugin_tag(
    plugin: str,
    ref: str,
    *,
    below: tuple[int, int, int] | None = None,
) -> tuple[tuple[int, int, int], str] | None:
    pattern = re.compile(rf"^{re.escape(plugin)}-v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)\Z")
    r = git("tag", "--merged", ref, "--list", f"{plugin}-v[0-9]*")
    best: tuple[tuple[int, int, int], str] | None = None
    for line in r.stdout.splitlines():
        tag = line.strip()
        m = pattern.match(tag)
        if not m:
            continue
        ver = (int(m.group(1)), int(m.group(2)), int(m.group(3)))
        if below is not None and ver >= below:
            continue
        if best is None or ver > best[0]:
            best = (ver, tag)
    return best


def _entry_from_text(
    sha: str,
    pr_number: int | None,
    raw_title: str,
    trailer_texts: list[str],
    release_note: str | None = None,
) -> ChangeEntry:
    parsed = parse_header(raw_title)
    all_upgrades: list[str] = []
    all_breaking: list[str] = []
    for text in trailer_texts:
        up, br = parse_trailers(text, validate=False)
        all_upgrades.extend(up)
        all_breaking.extend(br)
    upgrades = dedupe_texts(all_upgrades)
    breaking_notes = dedupe_texts(all_breaking)
    return ChangeEntry(
        sha=sha,
        pr_number=pr_number,
        raw_title=raw_title,
        commit_type=parsed.commit_type if parsed else None,
        scope=parsed.scope if parsed else None,
        breaking=bool((parsed and parsed.breaking) or breaking_notes),
        description=parsed.description if parsed else raw_title,
        upgrades=upgrades,
        breaking_notes=breaking_notes,
        release_note=release_note,
    )


def _fetch_pr_cached(
    pr_num: int,
    cache: dict[int, dict | None],
    *,
    required: bool,
) -> dict | None:
    if pr_num in cache:
        pr = cache[pr_num]
        if required and pr is None:
            raise Wrong(f"PR #{pr_num} not found on GitHub")
        return pr
    repo_slug = os.environ.get("GITHUB_REPOSITORY", "").strip()
    if not repo_slug:
        raise Wrong("--github requires GITHUB_REPOSITORY to be set")
    token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    api_base = os.environ.get("GITHUB_API_URL", "https://api.github.com").rstrip("/")
    pr = github_get_json(f"{api_base}/repos/{repo_slug}/pulls/{pr_num}", token)
    cache[pr_num] = pr
    if required and pr is None:
        raise Wrong(f"PR #{pr_num} not found on GitHub")
    return pr


def _branch_commit_bodies(parent1: str, parent2: str) -> list[str]:
    raw = git("log", "--no-merges", "--reverse", "--format=%B%x00", f"{parent1}..{parent2}").stdout
    return [chunk for chunk in raw.split("\x00") if chunk.strip()]


def _entries_for_commit(
    sha: str,
    prefixes: tuple[str, ...],
    *,
    use_github: bool,
    pr_cache: dict[int, dict | None],
) -> list[ChangeEntry]:
    parents, subject, body = commit_meta(sha)
    if len(parents) >= 2:
        m_pr = PR_MERGE_RE.match(subject)
        if m_pr:
            pr_num = int(m_pr.group(1))
            if use_github:
                pr = _fetch_pr_cached(pr_num, pr_cache, required=True)
                assert pr is not None
                title = (pr.get("title") or "").strip() or subject
                pr_body = pr.get("body") or ""
                return [_entry_from_text(sha, pr_num, title, [pr_body], extract_release_note(pr_body))]
            title = next((l.strip() for l in body.splitlines() if l.strip()), subject)
            bodies = [body, *_branch_commit_bodies(parents[0], parents[1])]
            return [_entry_from_text(sha, pr_num, title, bodies)]

        branch_shas = git("rev-list", "--no-merges", "--reverse", f"{parents[0]}..{parents[1]}").stdout.split()
        expanded: list[ChangeEntry] = []
        for bsha in branch_shas:
            bparents, bsubj, bbody = commit_meta(bsha)
            bfiles = commit_changed_files(bsha, bparents)
            if any(f.startswith(prefixes) for f in bfiles):
                expanded.append(_entry_from_text(bsha, None, bsubj, [bbody]))
        if expanded:
            return expanded
        return [_entry_from_text(sha, None, subject, [body])]

    m_sq = SQUASH_PR_RE.match(subject)
    if m_sq:
        clean_title, pr_num = m_sq.group(1).strip(), int(m_sq.group(2))
        if use_github:
            pr = _fetch_pr_cached(pr_num, pr_cache, required=False)
            if pr is not None and pr.get("merge_commit_sha") == sha:
                title = (pr.get("title") or "").strip() or clean_title
                pr_body = pr.get("body") or ""
                return [_entry_from_text(sha, pr_num, title, [pr_body], extract_release_note(pr_body))]
        return [_entry_from_text(sha, pr_num, clean_title, [body])]

    return [_entry_from_text(sha, None, subject, [body])]


def _collect_plugin_entries(
    from_tag: str | None,
    to_ref: str,
    prefixes: tuple[str, ...],
    *,
    use_github: bool,
    pr_cache: dict[int, dict | None],
) -> list[ChangeEntry]:
    rev_range = f"{from_tag}..{to_ref}" if from_tag else to_ref
    shas = git("rev-list", "--first-parent", "--reverse", rev_range).stdout.split()
    entries: list[ChangeEntry] = []
    for sha in shas:
        parents, _, _ = commit_meta(sha)
        files = commit_changed_files(sha, parents)
        if not any(f.startswith(prefixes) for f in files):
            continue
        entries.extend(_entries_for_commit(sha, prefixes, use_github=use_github, pr_cache=pr_cache))
    return entries


def compute_next_version(base: tuple[int, int, int] | None, entries: list[ChangeEntry]) -> tuple[str, str]:
    if base is None:
        return "0.1.0", "initial"
    major, minor, patch = base
    if any(e.breaking for e in entries):
        if major >= 1:
            return f"{major + 1}.0.0", "major"
        return f"0.{minor + 1}.0", "minor"
    if any(e.commit_type == "feat" or e.upgrades for e in entries):
        return f"{major}.{minor + 1}.0", "minor"
    return f"{major}.{minor}.{patch + 1}", "patch"


def _format_notice(text: str, ref: str) -> str:
    lines = text.splitlines()
    if len(lines) == 1:
        return f"- {lines[0]} ({ref})"
    if lines[0].lstrip().startswith(("- ", "* ")):
        indented = "\n".join(f"  {l}" if l.strip() else "" for l in lines)
        return f"- ({ref})\n{indented}"
    rest = "\n".join(f"  {l}" if l.strip() else "" for l in lines[1:])
    return f"- {lines[0]} ({ref})\n{rest}"


def _format_entry(entry: ChangeEntry, *, include_type: bool) -> str:
    ref = f"#{entry.pr_number}" if entry.pr_number is not None else f"`{entry.sha[:7]}`"
    if include_type and entry.commit_type:
        label = f"{entry.commit_type}({entry.scope})" if entry.scope else entry.commit_type
        head = f"**{label}:** {entry.description} ({ref})"
    elif entry.scope:
        head = f"**{entry.scope}:** {entry.description} ({ref})"
    else:
        head = f"{entry.description} ({ref})"
    if not entry.release_note:
        return f"- {head}"
    body = "\n".join(f"  {l}" if l.strip() else "" for l in entry.release_note.splitlines())
    return f"- {head}\n\n{body}"


def truncate_changelog(text: str, limit: int = MAX_CHANGELOG_BYTES) -> str:
    text = text.strip()
    if len(text.encode("utf-8")) <= limit:
        return text
    suffix = "\n\n- ... (truncated; see GitHub Release for full history)"
    budget = limit - len(suffix.encode("utf-8"))
    kept: list[str] = []
    used = 0
    for line in text.splitlines():
        piece = (line + "\n").encode("utf-8")
        if used + len(piece) > budget:
            break
        kept.append(line)
        used += len(piece)
    return ("\n".join(kept).rstrip() + suffix).strip()


def render_changelog(entries: list[ChangeEntry]) -> str:
    sections: list[str] = []

    notices: list[str] = []
    seen_norm: set[str] = set()
    for e in entries:
        ref = f"#{e.pr_number}" if e.pr_number is not None else f"`{e.sha[:7]}`"
        has_notice = False
        for up in e.upgrades:
            has_notice = True
            norm = " ".join(up.split())
            if norm not in seen_norm:
                seen_norm.add(norm)
                notices.append(_format_notice(up, ref))
        for br in e.breaking_notes:
            has_notice = True
            norm = " ".join(br.split())
            if norm not in seen_norm:
                seen_norm.add(norm)
                notices.append(_format_notice(f"**Breaking:** {br}", ref))
        if e.breaking and not has_notice:
            norm = " ".join(e.description.split())
            if norm not in seen_norm:
                seen_norm.add(norm)
                notices.append(_format_notice(f"**Breaking:** {e.description}", ref))
    if notices:
        sections.append("### Before upgrading\n\n" + "\n".join(notices))

    buckets: dict[str, list[str]] = {"feat": [], "fix": [], "perf": [], "other": []}
    for e in entries:
        if e.commit_type in ("feat", "fix", "perf"):
            buckets[e.commit_type].append(_format_entry(e, include_type=False))
        else:
            buckets["other"].append(_format_entry(e, include_type=True))

    for key, heading in (
        ("feat", "### Features"),
        ("fix", "### Fixes"),
        ("perf", "### Performance"),
        ("other", "### Other changes"),
    ):
        if buckets[key]:
            sections.append(f"{heading}\n\n" + "\n".join(buckets[key]))

    text = "\n\n".join(sections).strip()
    if not text:
        return "### Other changes\n\n- Maintenance release."
    return truncate_changelog(text, MAX_CHANGELOG_BYTES)


def read_index_at(ref: str) -> dict:
    if ref == "HEAD":
        return read_index()
    r = git("show", f"{ref}:steve-store.json", check=False)
    if r.returncode != 0:
        return {"store": STORE_FORMAT, "name": "", "plugins": []}
    try:
        index = json.loads(r.stdout)
    except ValueError:
        return {"store": STORE_FORMAT, "name": "", "plugins": []}
    return (
        index
        if isinstance(index, dict) and isinstance(index.get("plugins"), list)
        else {"store": STORE_FORMAT, "name": "", "plugins": []}
    )


def _dedupe_entries(entries: list[ChangeEntry]) -> list[ChangeEntry]:
    out: list[ChangeEntry] = []
    seen: set[tuple[str, int | None]] = set()
    for e in entries:
        key = (e.sha, e.pr_number)
        if key not in seen:
            seen.add(key)
            out.append(e)
    return out


def plan_releases(ref: str = "HEAD", *, use_github: bool = False) -> list[dict]:
    index = read_index_at(ref)
    ids = plugin_ids()
    for plugin in ids:
        manifest(plugin)
    git("rev-parse", "--verify", f"{ref}^{{commit}}")

    pr_cache: dict[int, dict | None] = {}
    planned: list[dict] = []

    for plugin in ids:
        prefixes = (f"plugins/{plugin}/",)
        tag_info = latest_plugin_tag(plugin, ref)
        idx_entry = released(index, plugin)
        idx_ver_str = released_version(idx_entry)
        idx_ver = parse_release_version(idx_ver_str) if idx_ver_str else None
        if idx_ver is not None and (tag_info is None or tag_info[0] < idx_ver):
            raise Wrong(
                f"{plugin}: steve-store.json has {format_version(idx_ver)} but git is missing tag "
                f"{plugin}-v{format_version(idx_ver)} (shallow clone? run with fetch-depth: 0 and fetch-tags: true)"
            )
        from_tag = tag_info[1] if tag_info else None
        entries = _dedupe_entries(
            _collect_plugin_entries(from_tag, ref, prefixes, use_github=use_github, pr_cache=pr_cache)
        )

        if tag_info is not None and not entries:
            if idx_ver is not None and tag_info[0] <= idx_ver:
                continue
            version_str = format_version(tag_info[0])
            prev_tag = latest_plugin_tag(plugin, ref, below=tag_info[0])
            resume_entries = _dedupe_entries(
                _collect_plugin_entries(
                    prev_tag[1] if prev_tag else None,
                    tag_info[1],
                    prefixes,
                    use_github=use_github,
                    pr_cache=pr_cache,
                )
            )
            planned.append(
                {
                    "id": plugin,
                    "version": version_str,
                    "previous": format_version(prev_tag[0]) if prev_tag else None,
                    "bump": "resume",
                    "changelog": render_changelog(resume_entries),
                    "commits": [e.sha[:7] for e in resume_entries],
                }
            )
            continue

        next_version, bump = compute_next_version(tag_info[0] if tag_info else None, entries)
        planned.append(
            {
                "id": plugin,
                "version": next_version,
                "previous": format_version(tag_info[0]) if tag_info else None,
                "bump": bump,
                "changelog": render_changelog(entries),
                "commits": [e.sha[:7] for e in entries],
            }
        )

    return sorted(planned, key=lambda item: item["id"])


# ---------------------------------------------------------------------------
# Packaging, indexing, and local library
# ---------------------------------------------------------------------------


def host_target() -> str:
    try:
        out = subprocess.run(["rustc", "-vV"], capture_output=True, text=True, check=True).stdout
        for line in out.splitlines():
            if line.startswith("host: "):
                return line[6:].strip()
    except (OSError, subprocess.CalledProcessError):
        pass
    machine = {"arm64": "aarch64", "amd64": "x86_64"}.get(os.uname().machine.lower(), os.uname().machine.lower())
    system = {"darwin": "apple-darwin", "linux": "unknown-linux-gnu"}.get(sys.platform)
    if system is None:
        raise Wrong(f"no target known for {sys.platform}; pass --target")
    return f"{machine}-{system}"


def default_targets_for(m: dict) -> list[str]:
    return [ANY_TARGET] if m["kind"] == "theme" else list(TARGETS)


def archive_name(plugin: str, version: str, target: str) -> str:
    return f"{plugin}-{version}-{target}.tar.gz"


def pack(stage: Path, to: Path) -> tuple[str, int]:
    """A `.tar.gz` of the regular files and directories under `stage`, the same bytes for the same
    files; returns `(sha256, size_bytes)`."""
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w", format=tarfile.GNU_FORMAT) as tar:
        for path in sorted(stage.rglob("*")):
            rel = path.relative_to(stage).as_posix()
            if path.is_symlink() or not (path.is_file() or path.is_dir()):
                raise Wrong(f"{rel}: an archive holds regular files and directories only")
            info = tarfile.TarInfo(rel)
            info.mtime, info.uid, info.gid, info.uname, info.gname = 0, 0, 0, "", ""
            if path.is_dir():
                info.type, info.mode = tarfile.DIRTYPE, 0o755
                tar.addfile(info)
            else:
                info.size = path.stat().st_size
                info.mode = 0o755 if os.access(path, os.X_OK) else 0o644
                with path.open("rb") as f:
                    tar.addfile(info, f)
    out = io.BytesIO()
    with gzip.GzipFile(fileobj=out, mode="wb", mtime=0, filename="") as gz:
        gz.write(raw.getvalue())
    data = out.getvalue()
    if not (1 <= len(data) <= MAX_ARCHIVE_BYTES):
        raise Wrong(f"{to.name}: archive size {len(data)} is out of bounds (1..={MAX_ARCHIVE_BYTES})")
    to.write_bytes(data)
    return hashlib.sha256(data).hexdigest(), len(data)


def _best_effort_versions() -> tuple[dict[str, str], dict[str, str]]:
    """Derive versions and optional changelogs for local/dev packaging without requiring full git history."""
    versions: dict[str, str] = {}
    changelogs: dict[str, str] = {}
    if in_git_repo():
        try:
            for item in plan_releases("HEAD", use_github=False):
                versions[item["id"]] = item["version"]
                changelogs[item["id"]] = item["changelog"]
        except Wrong:
            pass
    index = read_index()
    for plugin in plugin_ids():
        if plugin not in versions:
            ver = released_version(released(index, plugin))
            versions[plugin] = ver if ver else "0.1.0-dev"
    return versions, changelogs


def package(plugin: str, target: str, out: Path, version: str | None = None) -> tuple[str, str, str, int]:
    """Builds and packs one plugin; returns `(version, archive_filename, sha256, size_bytes)`."""
    m = manifest(plugin)
    if version is None:
        versions, _ = _best_effort_versions()
        version = versions[plugin]
    if not semver_ok(version):
        raise Wrong(f"--version {version!r} is not a semantic version")
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=f"stage-{plugin}-") as tmp:
        stage = Path(tmp)
        env = dict(os.environ, TARGET=target, STAGE=str(stage), VERSION=version, STEVE_PLUGIN_VERSION=version)
        subprocess.run(["bash", "package.sh"], cwd=PLUGINS / plugin, env=env, check=True)
        entry = stage / m["entry"]
        if m["kind"] in EXECUTABLE_KINDS:
            if not entry.is_file() or not os.access(entry, os.X_OK):
                raise Wrong(f"plugins/{plugin}/package.sh left no executable {m['entry']} in $STAGE")
        elif not entry.is_file():
            raise Wrong(f"plugins/{plugin}/package.sh left no file {m['entry']} in $STAGE")
        comp = m.get("companion")
        if comp is not None:
            comp_entry = stage / comp["entry"]
            if not comp_entry.is_file() or not os.access(comp_entry, os.X_OK):
                raise Wrong(
                    f"plugins/{plugin}/package.sh left no executable companion {comp['entry']} in $STAGE"
                )
        name = archive_name(plugin, version, target)
        sha, size_bytes = pack(stage, out / name)
        return version, name, sha, size_bytes


def version_entry_for(
    m: dict,
    version: str,
    artifacts: dict,
    changelog: str | None = None,
    released_at: int | None = None,
) -> dict:
    entry: dict = {"version": version}
    if released_at is not None:
        entry["released_at"] = released_at
    entry["protocol"] = m["protocol"]
    if "min_hub" in m and m["min_hub"] is not None:
        entry["min_hub"] = m["min_hub"]
    entry["entry"] = m["entry"]
    if changelog is not None and changelog.strip():
        entry["changelog"] = truncate_changelog(changelog.strip(), MAX_CHANGELOG_BYTES)
    if "config" in m:
        entry["config"] = m["config"]
    if "companion" in m and m["companion"] is not None:
        entry["companion"] = m["companion"]
    entry["artifacts"] = dict(sorted(artifacts.items()))
    return entry


def plugin_entry_for(m: dict, versions: list[dict]) -> dict:
    ordered_versions = sorted(versions, key=lambda v: semver_key(v["version"]), reverse=True)[:MAX_VERSIONS]
    entry: dict = {}
    for k in PLUGIN_META_KEYS:
        if k in m and m[k] is not None:
            entry[k] = m[k]
    entry["latest"] = ordered_versions[0]["version"]
    entry["versions"] = ordered_versions
    return entry


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def point_index(
    plugin: str,
    version: str,
    dist: Path,
    base: str,
    targets: list[str],
    changelog: str | None = None,
    released_at: int | None = None,
) -> None:
    m = manifest(plugin)
    if not semver_ok(version):
        raise Wrong(f"--version {version!r} is not a semantic version")
    if not base.startswith("https://"):
        raise Wrong("--base is the https:// address the archives are served under")
    if changelog is not None and not text_ok(changelog, MAX_CHANGELOG_BYTES):
        raise Wrong(f"changelog must be a non-empty string of at most {MAX_CHANGELOG_BYTES} bytes")
    if released_at is not None and not (is_int(released_at) and released_at >= 0):
        raise Wrong("--released-at must be a non-negative integer epoch ms")
    ts = now_ms() if released_at is None else released_at
    artifacts = {}
    for target in targets:
        archive = dist / archive_name(plugin, version, target)
        if not archive.is_file():
            raise Wrong(f"no {archive.name} in {dist}")
        sz = archive.stat().st_size
        if not (1 <= sz <= MAX_ARCHIVE_BYTES):
            raise Wrong(f"{archive.name}: size {sz} is out of bounds (1..={MAX_ARCHIVE_BYTES})")
        artifacts[target] = {
            "url": f"{base.rstrip('/')}/{archive.name}",
            "sha256": sha256_of(archive),
            "size_bytes": sz,
        }
    index = read_index()
    existing = released(index, plugin)
    prev_versions = [v for v in existing.get("versions", []) if v.get("version") != version] if existing else []
    new_ver = version_entry_for(m, version, artifacts, changelog, released_at=ts)
    entry = plugin_entry_for(m, [new_ver, *prev_versions])
    index["updated_at"] = ts
    index["plugins"] = sorted([p for p in index["plugins"] if p.get("id") != plugin] + [entry], key=lambda p: p["id"])
    check_index(index, known_plugin_ids=plugin_ids(), allow_relative_artifacts=False)
    write_index(index)
    print(f"steve-store.json: {plugin} {version} for {', '.join(targets)}")


def local(directory: Path, target: str | None, only: list[str]) -> None:
    directory = directory.resolve()
    directory.mkdir(parents=True, exist_ok=True)
    dist = directory / "dist"
    if dist.exists():
        shutil.rmtree(dist)
    versions, changelogs = _best_effort_versions()
    ts = now_ms()
    entries = []
    for plugin in only or plugin_ids():
        m = manifest(plugin)
        eff_target = target or (ANY_TARGET if m["kind"] == "theme" else host_target())
        ver, name, sha, size_bytes = package(plugin, eff_target, dist, version=versions.get(plugin))
        ver_entry = version_entry_for(
            m,
            ver,
            {eff_target: {"url": f"dist/{name}", "sha256": sha, "size_bytes": size_bytes}},
            changelogs.get(plugin),
            released_at=ts,
        )
        entries.append(plugin_entry_for(m, [ver_entry]))
    name = read_index()["name"]
    local_index = {"store": STORE_FORMAT, "name": name, "updated_at": ts, "plugins": entries}
    check_index(local_index, allow_relative_artifacts=True)
    write_index(local_index, directory / "steve-store.json")
    label = target or "host/any"
    print(f"{directory}: {len(entries)} plugin(s) for {label}. Add this directory as a library in Steve's Plugins page.")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check")

    p = sub.add_parser("lint")
    p.add_argument("--base", help="base ref for branch commit check")
    p.add_argument("--head", default="HEAD", help="head ref for branch commit check (default: HEAD)")
    p.add_argument("--range", dest="range_spec", metavar="FROM..TO", help="check commits/PRs in FROM..TO")
    p.add_argument("--pr-title", help="validate a single PR title")
    p.add_argument("--pr-body", type=Path, help="optional file containing a PR description to validate trailers")
    p.add_argument("--github-event", type=Path, help="validate the pull_request payload from a GitHub Actions event JSON")

    p = sub.add_parser("plan")
    p.add_argument("--ref", default="HEAD", help="commit to plan releases for (default: HEAD)")
    p.add_argument("--github", action="store_true", help="read live PR titles, trailers and release notes from GitHub API")
    p.add_argument("--out", type=Path, help="optional path to also write the JSON plan")

    p = sub.add_parser("package")
    p.add_argument("plugin")
    p.add_argument("--version", help="version to embed and name the archive (defaults to planned/index version)")
    p.add_argument("--target")
    p.add_argument("--out", type=Path, required=True)

    p = sub.add_parser("index")
    p.add_argument("plugin")
    p.add_argument("--version", required=True, help="released version to record in steve-store.json")
    p.add_argument("--dist", type=Path, required=True)
    p.add_argument("--base", required=True)
    p.add_argument("--target", action="append", help="instead of every default target for the plugin kind")
    p.add_argument("--released-at", type=int, help="release timestamp in epoch milliseconds (defaults to now)")
    cl = p.add_mutually_exclusive_group()
    cl.add_argument("--changelog", help="release changelog text")
    cl.add_argument("--changelog-file", type=Path, help="file containing release changelog text")

    p = sub.add_parser("local")
    p.add_argument("directory", type=Path)
    p.add_argument("--target")
    p.add_argument("--plugin", action="append", default=[])

    args = ap.parse_args()
    try:
        if args.cmd == "check":
            check()
        elif args.cmd == "lint":
            if args.github_event is not None:
                lint_github_event(args.github_event)
            elif args.pr_title is not None:
                try:
                    body = args.pr_body.read_text(encoding="utf-8") if args.pr_body else ""
                except OSError as e:
                    raise Wrong(f"cannot read {args.pr_body}: {e}") from None
                lint_pr(args.pr_title, body)
            else:
                lint_commits(args.base, args.head, args.range_spec)
        elif args.cmd == "plan":
            planned = plan_releases(args.ref, use_github=args.github)
            rendered = json.dumps(planned, indent=2, ensure_ascii=False)
            if args.out is not None:
                args.out.parent.mkdir(parents=True, exist_ok=True)
                args.out.write_text(rendered + "\n", encoding="utf-8")
            print(rendered)
        elif args.cmd == "package":
            m = manifest(args.plugin)
            eff_target = args.target or (ANY_TARGET if m["kind"] == "theme" else host_target())
            _, name, sha, size_bytes = package(args.plugin, eff_target, args.out, version=args.version)
            print(f"{args.out / name}  sha256 {sha}  size {size_bytes}")
        elif args.cmd == "index":
            m = manifest(args.plugin)
            changelog = args.changelog
            if args.changelog_file is not None:
                try:
                    changelog = args.changelog_file.read_text(encoding="utf-8").strip()
                except OSError as e:
                    raise Wrong(f"cannot read {args.changelog_file}: {e}") from None
            point_index(
                args.plugin,
                args.version,
                args.dist,
                args.base,
                args.target or default_targets_for(m),
                changelog,
                released_at=args.released_at,
            )
        elif args.cmd == "local":
            local(args.directory, args.target, args.plugin)
    except Wrong as e:
        print(f"store.py: {e}", file=sys.stderr)
        return 1
    except subprocess.CalledProcessError as e:
        print(f"store.py: {' '.join(map(str, e.cmd))} failed ({e.returncode})", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
