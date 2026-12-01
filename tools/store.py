#!/usr/bin/env python3
"""The library's index, `steve-store.json`, release planning, linting, and archives.

A plugin is a directory `plugins/<id>/` with

- `plugin.json`: its static metadata (id, name, summary, kind, contract, entry, homepage, config;
  no `version` or `artifacts`, both of which are produced at release time), and
- `package.sh`: builds it for `$TARGET` with `$VERSION` / `$STEVE_PLUGIN_VERSION` and puts the
  archive's files under `$STAGE`.

    store.py check                      manifests, Cargo placeholders, and the index are valid
    store.py lint [options]             validate Conventional Commits titles/commits and trailers
    store.py plan [--ref R] [--github] [--out FILE]
                                        compute plugins to release, next SemVer, and changelogs
    store.py package <id> --target T --out DIR [--version V]
                                        build DIR/<id>-<version>-<T>.tar.gz
    store.py index <id> --version V --dist DIR --base URL [--changelog-file FILE]
                                        update steve-store.json for a released plugin
    store.py local DIR                  build a directory library of every plugin for this machine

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
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parent.parent
INDEX = ROOT / "steve-store.json"
PLUGINS = ROOT / "plugins"

# The targets Steve itself is released for; a release of a plugin has an archive for each.
TARGETS = ["aarch64-apple-darwin", "x86_64-unknown-linux-gnu"]

ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,39}\Z")
SEMVER = re.compile(r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?\Z")
RELEASE_SEMVER = re.compile(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)\Z")
DEV_CARGO_VERSION = "0.0.0-dev"

KINDS = {"channel": {1}, "connector": {1}}
MANIFEST_KEYS = ["id", "name", "summary", "kind", "contract", "entry", "homepage", "config"]
MAX_PLUGINS, MAX_FIELDS, MAX_CHANGELOG_BYTES = 200, 20, 16384

# Plugins whose binary is built from another plugin's Cargo.toml. Plugins sharing a Cargo package
# are released together at the exact same version.
SHARED_CARGO = {"openlark-connector": "openlark"}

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


def text_ok(v, limit: int) -> bool:
    def one(s) -> bool:
        return isinstance(s, str) and bool(s.strip()) and len(s.encode()) <= limit

    if isinstance(v, dict):
        return 0 < len(v) <= 20 and all(isinstance(k, str) and one(s) for k, s in v.items())
    return one(v)


def path_ok(s) -> bool:
    return isinstance(s, str) and 0 < len(s) <= 200 and not s.startswith("/") and all(
        part not in ("", ".", "..") for part in s.split("/")
    )


def parse_release_version(text: str) -> tuple[int, int, int] | None:
    m = RELEASE_SEMVER.match(text)
    if not m:
        return None
    return tuple(int(x) for x in m.groups())  # type: ignore[return-value]


def format_version(ver: tuple[int, int, int]) -> str:
    return f"{ver[0]}.{ver[1]}.{ver[2]}"


def check_manifest(m: dict, where: str, *, require_version: bool) -> None:
    def need(ok: bool, what: str) -> None:
        if not ok:
            raise Wrong(f"{where}: {what}")

    need(isinstance(m, dict), "not an object")
    need(
        isinstance(m.get("id"), str) and bool(ID.match(m["id"])),
        "id is a lowercase letter or digit, then a-z 0-9 - _ (40 at most)",
    )
    need(text_ok(m.get("name"), 100), "name is a string or a map from language to string")
    need(text_ok(m.get("summary"), 500), "summary is a string or a map from language to string")
    if require_version:
        need(isinstance(m.get("version"), str) and bool(SEMVER.match(m["version"])), "version is a semantic version")
    kind, contract = m.get("kind"), m.get("contract")
    need(kind in KINDS, f"kind is one of {sorted(KINDS)}")
    need(
        isinstance(contract, int) and contract in KINDS[kind],
        f"contract of a {kind} plugin is one of {sorted(KINDS[kind])}",
    )
    need(path_ok(m.get("entry")), "entry is a path inside the archive")
    home = m.get("homepage")
    need(home is None or (isinstance(home, str) and home.startswith("https://")), "homepage is https://")
    config = m.get("config", [])
    need(isinstance(config, list) and len(config) <= MAX_FIELDS, f"config is a list of at most {MAX_FIELDS} settings")
    seen = set()
    for f in config:
        need(
            isinstance(f, dict) and isinstance(f.get("key"), str) and bool(ID.match(f["key"])),
            "a setting's key is like an id",
        )
        need(f["key"] not in seen, f"setting {f['key']} twice")
        seen.add(f["key"])
        need(text_ok(f.get("label"), 100), f"setting {f['key']}: label")
        need("hint" not in f or text_ok(f["hint"], 300), f"setting {f['key']}: hint")
        need(
            all(isinstance(f.get(k, False), bool) for k in ("secret", "required")),
            f"setting {f['key']}: secret and required are true or false",
        )


def cargo_owner(plugin: str) -> str:
    return SHARED_CARGO.get(plugin, plugin)


def cargo_toml_for(plugin: str) -> Path | None:
    direct = PLUGINS / plugin / "Cargo.toml"
    if direct.is_file():
        return direct
    owner = SHARED_CARGO.get(plugin)
    if owner:
        shared = PLUGINS / owner / "Cargo.toml"
        if shared.is_file():
            return shared
    return None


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


def cargo_groups(ids: list[str]) -> list[list[str]]:
    known = set(ids)
    grouped: dict[str, list[str]] = {}
    for plugin in ids:
        owner = cargo_owner(plugin)
        key = owner if owner in known else plugin
        grouped.setdefault(key, []).append(plugin)
    return sorted((sorted(members) for members in grouped.values()), key=lambda g: g[0])


def manifest(plugin: str) -> dict:
    path = PLUGINS / plugin / "plugin.json"
    if not path.is_file():
        raise Wrong(f"no plugins/{plugin}/plugin.json")
    try:
        m = json.loads(path.read_text(encoding="utf-8"))
    except ValueError as e:
        raise Wrong(f"plugins/{plugin}/plugin.json: {e}") from None
    if isinstance(m, dict) and "version" in m:
        raise Wrong(
            f"plugins/{plugin}/plugin.json: version is derived from Conventional Commits at release time; "
            "remove it from plugin.json"
        )
    check_manifest(m, f"plugins/{plugin}/plugin.json", require_version=False)
    if m["id"] != plugin:
        raise Wrong(f"plugins/{plugin}/plugin.json: id is {m['id']!r}, the directory is {plugin!r}")
    extra = sorted(set(m) - set(MANIFEST_KEYS))
    if extra:
        raise Wrong(
            f"plugins/{plugin}/plugin.json: {', '.join(extra)} is not part of a manifest "
            "(version, changelog and artifacts are written by a release)"
        )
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


def read_index() -> dict:
    try:
        index = json.loads(INDEX.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        raise Wrong(f"steve-store.json: {e}") from None
    if index.get("store") != 1 or not text_ok(index.get("name"), 100) or not isinstance(index.get("plugins"), list):
        raise Wrong('steve-store.json: needs "store": 1, a name and a list of plugins')
    return index


def write_index(index: dict, to: Path = INDEX) -> None:
    to.write_text(json.dumps(index, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def released(index: dict, plugin: str) -> dict | None:
    return next((p for p in index["plugins"] if p.get("id") == plugin), None)


def check() -> None:
    index = read_index()
    ids = plugin_ids()
    if len(index["plugins"]) > MAX_PLUGINS:
        raise Wrong(f"steve-store.json lists more than {MAX_PLUGINS} plugins")
    for plugin in ids:
        if plugin in SHARED_CARGO and SHARED_CARGO[plugin] not in ids:
            raise Wrong(f"plugins/{plugin}: SHARED_CARGO points to missing plugins/{SHARED_CARGO[plugin]}")
        manifest(plugin)
        if not (PLUGINS / plugin / "package.sh").is_file():
            raise Wrong(f"no plugins/{plugin}/package.sh")
    seen = set()
    by_id: dict[str, dict] = {}
    for entry in index["plugins"]:
        where = f"steve-store.json: {entry.get('id')!r}"
        check_manifest(entry, where, require_version=True)
        if entry["id"] in seen:
            raise Wrong(f"{where} is listed twice")
        seen.add(entry["id"])
        by_id[entry["id"]] = entry
        if entry["id"] not in ids:
            raise Wrong(f"{where} has no directory under plugins/")
        if "changelog" in entry and not text_ok(entry["changelog"], MAX_CHANGELOG_BYTES):
            raise Wrong(f"{where}: changelog is a non-empty string (at most {MAX_CHANGELOG_BYTES} bytes) or language map")
        artifacts = entry.get("artifacts")
        if not isinstance(artifacts, dict) or not artifacts:
            raise Wrong(f"{where} has no artifacts")
        for target, a in artifacts.items():
            ok = isinstance(a, dict) and isinstance(a.get("url"), str) and a["url"].startswith("https://")
            if not ok or not re.fullmatch(r"[0-9a-f]{64}", str(a.get("sha256"))):
                raise Wrong(f"{where}: artifact for {target} needs an https:// url and a sha256")
    for group in cargo_groups(ids):
        versions = {p: by_id[p]["version"] for p in group if p in by_id}
        if len(set(versions.values())) > 1:
            detail = ", ".join(f"{p}={v}" for p, v in sorted(versions.items()))
            raise Wrong(f"steve-store.json: plugins sharing a Cargo package must have the same version ({detail})")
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

    # Strip trailers and collapse consecutive blank lines outside fences.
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

        # Local non-PR merge commit: expand non-merge commits from the merged branch that touched `prefixes`.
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
        return "### Other changes\n\n- Synchronized release with shared package."
    suffix = "\n\n- ... (truncated; see GitHub Release for full history)"
    if len(text.encode("utf-8")) > MAX_CHANGELOG_BYTES:
        budget = MAX_CHANGELOG_BYTES - len(suffix.encode("utf-8"))
        kept: list[str] = []
        used = 0
        for line in text.splitlines():
            piece = (line + "\n").encode("utf-8")
            if used + len(piece) > budget:
                break
            kept.append(line)
            used += len(piece)
        text = ("\n".join(kept).rstrip() + suffix).strip()
    return text


def read_index_at(ref: str) -> dict:
    if ref == "HEAD":
        return read_index()
    r = git("show", f"{ref}:steve-store.json", check=False)
    if r.returncode != 0:
        return {"store": 1, "name": "", "plugins": []}
    try:
        index = json.loads(r.stdout)
    except ValueError:
        return {"store": 1, "name": "", "plugins": []}
    return index if isinstance(index, dict) and isinstance(index.get("plugins"), list) else {"store": 1, "name": "", "plugins": []}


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

    for group in cargo_groups(ids):
        prefixes = tuple(f"plugins/{m}/" for m in group)
        member_tags: dict[str, tuple[tuple[int, int, int], str] | None] = {}
        member_idx: dict[str, tuple[int, int, int] | None] = {}
        member_entries: dict[str, list[ChangeEntry]] = {}

        for plugin in group:
            tag_info = latest_plugin_tag(plugin, ref)
            idx_entry = released(index, plugin)
            idx_ver = parse_release_version(idx_entry["version"]) if idx_entry else None
            if idx_ver is not None and (tag_info is None or tag_info[0] < idx_ver):
                raise Wrong(
                    f"{plugin}: steve-store.json has {format_version(idx_ver)} but git is missing tag "
                    f"{plugin}-v{format_version(idx_ver)} (shallow clone? run with fetch-depth: 0 and fetch-tags: true)"
                )
            member_tags[plugin] = tag_info
            member_idx[plugin] = idx_ver
            from_tag = tag_info[1] if tag_info else None
            member_entries[plugin] = _collect_plugin_entries(
                from_tag, ref, prefixes, use_github=use_github, pr_cache=pr_cache
            )

        tagged = [(p, t) for p, t in member_tags.items() if t is not None]
        if not tagged:
            group_base = None
            source_members = group
            has_new_commits = True
        else:
            group_base = max(t[0] for _, t in tagged)
            source_members = [p for p, t in tagged if t[0] == group_base]
            has_new_commits = any(member_entries[p] for p in source_members)

        if not has_new_commits:
            assert group_base is not None
            needs_resume = any(
                member_tags[p] is None
                or member_tags[p][0] < group_base
                or member_idx[p] is None
                or member_tags[p][0] > member_idx[p]
                for p in group
            )
            if not needs_resume:
                continue

            version_str = format_version(group_base)
            resume_entries: dict[str, list[ChangeEntry]] = {}
            resume_prev: dict[str, tuple[tuple[int, int, int], str] | None] = {}
            for plugin in group:
                prev_tag = latest_plugin_tag(plugin, ref, below=group_base)
                resume_prev[plugin] = prev_tag
                tag_info = member_tags[plugin]
                to_ref = tag_info[1] if (tag_info is not None and tag_info[0] == group_base) else ref
                resume_entries[plugin] = _collect_plugin_entries(
                    prev_tag[1] if prev_tag else None,
                    to_ref,
                    prefixes,
                    use_github=use_github,
                    pr_cache=pr_cache,
                )
            group_resume_entries = _dedupe_entries([e for p in group for e in resume_entries[p]])
            for plugin in group:
                entries = resume_entries[plugin] or group_resume_entries
                prev_tag = resume_prev[plugin]
                planned.append(
                    {
                        "id": plugin,
                        "version": version_str,
                        "previous": format_version(prev_tag[0]) if prev_tag else None,
                        "bump": "resume",
                        "changelog": render_changelog(entries),
                        "commits": [e.sha[:7] for e in entries],
                    }
                )
            continue

        group_entries = _dedupe_entries([e for p in source_members for e in member_entries[p]])
        next_version, bump = compute_next_version(group_base, group_entries)

        for plugin in group:
            entries = member_entries[plugin] or group_entries
            tag_info = member_tags[plugin]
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


def archive_name(plugin: str, version: str, target: str) -> str:
    return f"{plugin}-{version}-{target}.tar.gz"


def pack(stage: Path, to: Path) -> str:
    """A `.tar.gz` of the regular files and directories under `stage`, the same bytes for the same
    files; returns its sha256."""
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
    to.write_bytes(data)
    return hashlib.sha256(data).hexdigest()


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
            entry = released(index, plugin)
            versions[plugin] = entry["version"] if entry and isinstance(entry.get("version"), str) else "0.1.0-dev"
    return versions, changelogs


def package(plugin: str, target: str, out: Path, version: str | None = None) -> tuple[str, str, str]:
    """Builds and packs one plugin; returns `(version, archive_filename, sha256)`."""
    m = manifest(plugin)
    if version is None:
        versions, _ = _best_effort_versions()
        version = versions[plugin]
    if not SEMVER.match(version):
        raise Wrong(f"--version {version!r} is not a semantic version")
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=f"stage-{plugin}-") as tmp:
        stage = Path(tmp)
        env = dict(os.environ, TARGET=target, STAGE=str(stage), VERSION=version, STEVE_PLUGIN_VERSION=version)
        subprocess.run(["bash", "package.sh"], cwd=PLUGINS / plugin, env=env, check=True)
        entry = stage / m["entry"]
        if not entry.is_file() or not os.access(entry, os.X_OK):
            raise Wrong(f"plugins/{plugin}/package.sh left no executable {m['entry']} in $STAGE")
        name = archive_name(plugin, version, target)
        return version, name, pack(stage, out / name)


def entry_for(m: dict, version: str, artifacts: dict, changelog: str | None = None) -> dict:
    entry: dict = {}
    for k in MANIFEST_KEYS:
        if k in m:
            entry[k] = m[k]
        if k == "kind":
            entry["version"] = version
    if changelog is not None and changelog.strip():
        entry["changelog"] = changelog.strip()
    entry["artifacts"] = dict(sorted(artifacts.items()))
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
) -> None:
    m = manifest(plugin)
    if not SEMVER.match(version):
        raise Wrong(f"--version {version!r} is not a semantic version")
    if not base.startswith("https://"):
        raise Wrong("--base is the https:// address the archives are served under")
    if changelog is not None and not text_ok(changelog, MAX_CHANGELOG_BYTES):
        raise Wrong(f"changelog must be a non-empty string of at most {MAX_CHANGELOG_BYTES} bytes")
    artifacts = {}
    for target in targets:
        archive = dist / archive_name(plugin, version, target)
        if not archive.is_file():
            raise Wrong(f"no {archive.name} in {dist}")
        artifacts[target] = {"url": f"{base.rstrip('/')}/{archive.name}", "sha256": sha256_of(archive)}
    index = read_index()
    entry = entry_for(m, version, artifacts, changelog)
    index["plugins"] = sorted([p for p in index["plugins"] if p.get("id") != plugin] + [entry], key=lambda p: p["id"])
    write_index(index)
    print(f"steve-store.json: {plugin} {version} for {', '.join(targets)}")


def local(directory: Path, target: str, only: list[str]) -> None:
    directory = directory.resolve()
    directory.mkdir(parents=True, exist_ok=True)
    dist = directory / "dist"
    if dist.exists():
        shutil.rmtree(dist)
    versions, changelogs = _best_effort_versions()
    entries = []
    for plugin in only or plugin_ids():
        ver, name, sha = package(plugin, target, dist, version=versions.get(plugin))
        entries.append(
            entry_for(
                manifest(plugin),
                ver,
                {target: {"url": f"dist/{name}", "sha256": sha}},
                changelogs.get(plugin),
            )
        )
    name = read_index()["name"]
    write_index({"store": 1, "name": name, "plugins": entries}, directory / "steve-store.json")
    print(f"{directory}: {len(entries)} plugin(s) for {target}. Add this directory as a library in Steve's Plugins page.")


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
    p.add_argument("--target", action="append", help="instead of every released target")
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
            _, name, sha = package(args.plugin, args.target or host_target(), args.out, version=args.version)
            print(f"{args.out / name}  sha256 {sha}")
        elif args.cmd == "index":
            changelog = args.changelog
            if args.changelog_file is not None:
                try:
                    changelog = args.changelog_file.read_text(encoding="utf-8").strip()
                except OSError as e:
                    raise Wrong(f"cannot read {args.changelog_file}: {e}") from None
            point_index(args.plugin, args.version, args.dist, args.base, args.target or TARGETS, changelog)
        elif args.cmd == "local":
            local(args.directory, args.target or host_target(), args.plugin)
    except Wrong as e:
        print(f"store.py: {e}", file=sys.stderr)
        return 1
    except subprocess.CalledProcessError as e:
        print(f"store.py: {' '.join(map(str, e.cmd))} failed ({e.returncode})", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
