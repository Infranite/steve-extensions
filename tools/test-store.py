#!/usr/bin/env python3
"""store.py contract tests: v2 manifests (provider/driver/theme + companion), Cargo placeholders,
Conventional Commits linting, git-based release planning, archives, and v2 index writing."""

import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path
from unittest import mock
import urllib.error

HERE = Path(__file__).resolve().parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(HERE))
import store  # noqa: E402


def run(root: Path, *args: str, ok: bool = True, env: dict | None = None) -> str:
    merged_env = {k: v for k, v in os.environ.items() if k not in ("GITHUB_TOKEN", "GH_TOKEN")}
    if env:
        for k, v in env.items():
            if v is None:
                merged_env.pop(k, None)
            else:
                merged_env[k] = v
    done = subprocess.run(
        [sys.executable, str(root / "tools/store.py"), *args],
        capture_output=True,
        text=True,
        env=merged_env,
    )
    assert (done.returncode == 0) == ok, f"store.py {' '.join(args)}: {done.returncode}\n{done.stdout}{done.stderr}"
    return done.stdout + done.stderr


def git(root: Path, *args: str) -> str:
    env = dict(
        os.environ,
        GIT_AUTHOR_NAME="Test Bot",
        GIT_AUTHOR_EMAIL="test@example.invalid",
        GIT_COMMITTER_NAME="Test Bot",
        GIT_COMMITTER_EMAIL="test@example.invalid",
        GIT_TERMINAL_PROMPT="0",
    )
    done = subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True, env=env)
    assert done.returncode == 0, f"git {' '.join(args)}: {done.returncode}\n{done.stdout}{done.stderr}"
    return done.stdout.strip()


def init_library(root: Path) -> None:
    (root / "tools").mkdir(parents=True)
    shutil.copy(HERE / "store.py", root / "tools/store.py")
    (root / "steve-store.json").write_text(json.dumps({"store": 2, "name": "Test", "plugins": []}))


def provider_manifest(pid: str = "echo", **overrides) -> dict:
    base = {
        "id": pid,
        "kind": "provider",
        "platform": "example",
        "platform_name": {"en": "Example Chat", "zh-CN": "示例聊天"},
        "identities": ["self"],
        "name": {"en": "Echo", "zh-CN": "回声"},
        "summary": "Says it back",
        "capabilities": [
            {"id": "im.receive", "risk": "read"},
            {"id": "im.send", "risk": "act_as_user"},
        ],
        "homepage": "https://example.org/plugins/echo",
        "revoke_hint": "example-gateway cred revoke <id>",
        "protocol": 2,
        "min_hub": "0.9.0",
        "entry": f"bin/{pid}",
        "config": [
            {"key": "address", "label": "Address", "required": True, "secret": False},
            {"key": "token", "label": "Token", "required": True, "secret": True},
        ],
    }
    base.update(overrides)
    return base


def index_plugin_entry(m: dict, version: str, art: dict, *, released_at: int = 1796140800000) -> dict:
    ver_entry = store.version_entry_for(m, version, art, released_at=released_at)
    return store.plugin_entry_for(m, [ver_entry])


def test_v2_manifest_package_index_versions_and_local() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "library"
        init_library(root)
        plugin = root / "plugins/echo"
        plugin.mkdir(parents=True)
        companion = {
            "id": "gateway",
            "entry": "bin/echo-gateway",
            "args": ["--mode", "local"],
            "scope": "per_instance",
            "health": {"kind": "unix_socket", "socket": "gateway.sock"},
            "config": [{"key": "region", "label": "Region", "required": False, "secret": False}],
        }
        manifest = provider_manifest("echo", companion=companion)
        (plugin / "plugin.json").write_text(json.dumps(manifest))
        (plugin / "package.sh").write_text(
            'set -eu\nmkdir -p "$STAGE/bin"\n'
            'printf \'#!/bin/sh\\necho %s %s %s\\n\' "$TARGET" "$VERSION" "$STEVE_PLUGIN_VERSION" > "$STAGE/bin/echo"\n'
            'printf \'#!/bin/sh\\necho gw\\n\' > "$STAGE/bin/echo-gateway"\n'
            'chmod +x "$STAGE/bin/echo" "$STAGE/bin/echo-gateway"\n'
            'echo notes > "$STAGE/README"\n'
        )

        assert "1 plugin(s), 0 released" in run(root, "check")

        # deterministic archives, 755/644 modes only, VERSION and STEVE_PLUGIN_VERSION injected, companion verified
        dist = root / "dist"
        for target in ("aarch64-apple-darwin", "x86_64-unknown-linux-gnu"):
            run(root, "package", "echo", "--version", "0.1.0", "--target", target, "--out", str(dist))
        one = dist / "echo-0.1.0-aarch64-apple-darwin.tar.gz"
        first = one.read_bytes()
        run(root, "package", "echo", "--version", "0.1.0", "--target", "aarch64-apple-darwin", "--out", str(dist))
        assert one.read_bytes() == first
        with tarfile.open(one) as tar:
            modes = {m.name: (m.mode, m.isfile()) for m in tar.getmembers()}
            script = tar.extractfile("bin/echo").read().decode()
        assert modes == {
            "README": (0o644, True),
            "bin": (0o755, False),
            "bin/echo": (0o755, True),
            "bin/echo-gateway": (0o755, True),
        }, modes
        assert "aarch64-apple-darwin 0.1.0 0.1.0" in script, script

        # missing companion executable in $STAGE fails loudly
        (plugin / "plugin.json").write_text(
            json.dumps({**manifest, "companion": {**companion, "entry": "bin/missing-gw"}})
        )
        assert "left no executable companion" in run(
            root, "package", "echo", "--version", "0.1.0", "--target", "t", "--out", str(dist), ok=False
        )
        (plugin / "plugin.json").write_text(json.dumps(manifest))

        # index writes v2 schema: store=2, updated_at, latest, versions[], released_at, protocol, companion, size_bytes
        base = "https://example.org/releases/echo-v0.1.0"
        notes = root / "notes.md"
        notes.write_text("### Features\n\n- Initial release (#1)\n")
        run(root, "index", "echo", "--version", "0.1.0", "--dist", str(dist), "--base", "http://example.org", ok=False)
        run(root, "index", "echo", "--version", "0.1.0", "--dist", str(root / "nowhere"), "--base", base, ok=False)
        assert json.loads((root / "steve-store.json").read_text())["plugins"] == []

        run(
            root,
            "index",
            "echo",
            "--version",
            "0.1.0",
            "--dist",
            str(dist),
            "--base",
            base,
            "--released-at",
            "1796140800000",
            "--changelog-file",
            str(notes),
        )
        idx = json.loads((root / "steve-store.json").read_text())
        assert idx["store"] == 2 and idx["updated_at"] == 1796140800000
        entry = idx["plugins"][0]
        assert entry["kind"] == "provider" and entry["platform"] == "example"
        assert entry["identities"] == ["self"] and entry["latest"] == "0.1.0"
        assert entry["revoke_hint"] == "example-gateway cred revoke <id>"
        assert len(entry["versions"]) == 1
        v01 = entry["versions"][0]
        assert v01["version"] == "0.1.0" and v01["protocol"] == 2 and v01["min_hub"] == "0.9.0"
        assert v01["released_at"] == 1796140800000
        assert v01["changelog"] == "### Features\n\n- Initial release (#1)"
        assert v01["companion"] == companion
        assert v01["config"] == manifest["config"]
        mac = v01["artifacts"]["aarch64-apple-darwin"]
        assert mac == {
            "url": f"{base}/{one.name}",
            "sha256": hashlib.sha256(first).hexdigest(),
            "size_bytes": len(first),
        }, mac
        assert sorted(v01["artifacts"]) == ["aarch64-apple-darwin", "x86_64-unknown-linux-gnu"]
        assert "1 plugin(s), 1 released" in run(root, "check")

        # multi-version retention: up to 5 versions kept sorted descending by SemVer, coexisting protocol 1 & 2
        for idx_num, (ver, proto) in enumerate(
            [("0.0.9", 1), ("0.2.0", 2), ("0.3.0", 2), ("0.4.0", 2), ("0.5.0", 2)], start=1
        ):
            (plugin / "plugin.json").write_text(json.dumps({**manifest, "protocol": proto}))
            for target in ("aarch64-apple-darwin", "x86_64-unknown-linux-gnu"):
                run(root, "package", "echo", "--version", ver, "--target", target, "--out", str(dist))
            run(
                root,
                "index",
                "echo",
                "--version",
                ver,
                "--dist",
                str(dist),
                "--base",
                f"https://example.org/releases/echo-v{ver}",
                "--released-at",
                str(1796140800000 + idx_num * 1000),
            )
        entry = json.loads((root / "steve-store.json").read_text())["plugins"][0]
        assert entry["latest"] == "0.5.0"
        assert [v["version"] for v in entry["versions"]] == ["0.5.0", "0.4.0", "0.3.0", "0.2.0", "0.1.0"]
        assert "1 plugin(s), 1 released" in run(root, "check")
        (plugin / "plugin.json").write_text(json.dumps(manifest))

        # local directory library emits valid store=2 index with relative URLs and size_bytes
        out = Path(tmp) / "local"
        run(root, "local", str(out), "--target", "x86_64-unknown-linux-gnu")
        local = json.loads((out / "steve-store.json").read_text())
        assert local["store"] == 2 and isinstance(local["updated_at"], int)
        ver_local = local["plugins"][0]["versions"][0]
        artifact = ver_local["artifacts"]["x86_64-unknown-linux-gnu"]
        assert artifact["url"] == "dist/echo-0.5.0-x86_64-unknown-linux-gnu.tar.gz"
        raw = (out / artifact["url"]).read_bytes()
        assert hashlib.sha256(raw).hexdigest() == artifact["sha256"]
        assert artifact["size_bytes"] == len(raw)

        # v1 index refused
        raw_v2 = (root / "steve-store.json").read_text()
        (root / "steve-store.json").write_text(json.dumps({**json.loads(raw_v2), "store": 1}))
        assert '"store": 2' in run(root, "check", ok=False)
        (root / "steve-store.json").write_text(raw_v2)

        # refused manifest fields and invalid v2 constraints
        for change, said in [
            ({"version": "0.1.0"}, "remove version/latest/versions"),
            ({"latest": "0.1.0"}, "remove version/latest/versions"),
            ({"contract": 2}, "replaced by 'protocol'"),
            ({"id": "other"}, "the directory is"),
            ({"artifacts": {}}, "not part of a manifest"),
            ({"changelog": "hi"}, "not part of a manifest"),
            ({"kind": "channel"}, "kind is one of"),
            ({"kind": "connector"}, "kind is one of"),
            ({"platform": None}, "valid platform id"),
            ({"identities": []}, "at least one identity"),
            ({"identities": ["self", "self"]}, "duplicate identity"),
            ({"capabilities": [{"id": "BAD CAP"}]}, "invalid or duplicate capability"),
            ({"capabilities": [{"id": "im.send", "risk": "sudo"}]}, "risk must be one of"),
            ({"revoke_hint": "line1\nline2"}, "revoke_hint"),
            ({"protocol": 99}, "protocol of a provider plugin"),
            ({"min_hub": "not-semver"}, "min_hub"),
            ({"entry": "../echo"}, "entry is a path inside"),
            ({"companion": {**companion, "entry": "../gw"}}, "companion entry"),
            ({"companion": {**companion, "scope": "global"}}, "companion scope"),
            ({"companion": {**companion, "health": {"kind": "http", "path": "no-slash"}}}, "must start with '/'"),
            ({"companion": {**companion, "health": {"kind": "unix_socket", "socket": ".hidden"}}}, "unix socket name"),
            ({"companion": {**companion, "args": ["bad\narg"]}}, "control characters"),
        ]:
            (plugin / "plugin.json").write_text(json.dumps({**manifest, **change}))
            assert said in run(root, "check", ok=False), change

        # symlinks rejected by pack
        (plugin / "plugin.json").write_text(json.dumps(manifest))
        with (plugin / "package.sh").open("a") as f:
            f.write('ln -s /bin/sh "$STAGE/bin/sh"\n')
        assert "regular files and directories only" in run(
            root, "package", "echo", "--version", "0.1.0", "--target", "t", "--out", str(dist), ok=False
        )


def test_driver_theme_cargo_and_changelog_limits() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "library"
        init_library(root)

        # driver plugin with Cargo.toml placeholder
        drv_dir = root / "plugins/s3-backup"
        drv_dir.mkdir(parents=True)
        (drv_dir / "package.sh").write_text(
            'set -eu\nmkdir -p "$STAGE/bin"\nprintf \'#!/bin/sh\\necho drv\\n\' > "$STAGE/bin/s3-backup"\nchmod +x "$STAGE/bin/s3-backup"\n'
        )
        (drv_dir / "Cargo.toml").write_text('[package]\nname = "s3-backup"\nversion = "0.0.0-dev"\n')
        drv_manifest = {
            "id": "s3-backup",
            "kind": "driver",
            "name": "S3 Backup",
            "summary": "Backup driver",
            "protocol": 1,
            "entry": "bin/s3-backup",
            "config": [],
        }
        (drv_dir / "plugin.json").write_text(json.dumps(drv_manifest))

        # theme plugin (non-executable entry, target "any", companion forbidden)
        th_dir = root / "plugins/ocean"
        th_dir.mkdir(parents=True)
        (th_dir / "package.sh").write_text('set -eu\necho \'{"accent":"#0066cc"}\' > "$STAGE/theme.json"\n')
        th_manifest = {
            "id": "ocean",
            "kind": "theme",
            "name": {"en": "Ocean", "zh-CN": "海洋"},
            "summary": {"en": "A blue accent theme", "zh-CN": "蓝色强调主题"},
            "protocol": 1,
            "entry": "theme.json",
        }
        (th_dir / "plugin.json").write_text(json.dumps(th_manifest))
        assert "2 plugin(s), 0 released" in run(root, "check")

        # theme rejects companion daemon
        (th_dir / "plugin.json").write_text(
            json.dumps(
                {
                    **th_manifest,
                    "companion": {"id": "gw", "entry": "bin/gw", "health": {"kind": "http", "path": "/healthz"}},
                }
            )
        )
        assert "theme plugin cannot declare a companion" in run(root, "check", ok=False)
        (th_dir / "plugin.json").write_text(json.dumps(th_manifest))

        # Cargo.toml must stay on 0.0.0-dev
        (drv_dir / "Cargo.toml").write_text('[package]\nname = "s3-backup"\nversion = "0.1.4"\n')
        assert "0.0.0-dev" in run(root, "check", ok=False)
        (drv_dir / "Cargo.toml").write_text('[package]\nname = "s3-backup"\nversion = "0.0.0-dev"\n')

        # theme packages & indexes with default target "any"
        dist = root / "dist"
        run(root, "package", "ocean", "--version", "1.0.0", "--out", str(dist))
        assert (dist / "ocean-1.0.0-any.tar.gz").is_file()
        run(
            root,
            "index",
            "ocean",
            "--version",
            "1.0.0",
            "--dist",
            str(dist),
            "--base",
            "https://example.org/releases/ocean-v1.0.0",
        )
        idx = json.loads((root / "steve-store.json").read_text())
        assert "any" in idx["plugins"][0]["versions"][0]["artifacts"]
        assert "2 plugin(s), 1 released" in run(root, "check")

        # changelog > 2000 bytes refused by index, while truncate_changelog enforces <= 2000 bytes
        huge_notes = root / "huge.md"
        huge_notes.write_text("- item\n" * 400)
        assert "at most 2000 bytes" in run(
            root,
            "index",
            "ocean",
            "--version",
            "1.0.1",
            "--dist",
            str(dist),
            "--base",
            "https://example.org/releases/ocean-v1.0.1",
            "--changelog-file",
            str(huge_notes),
            ok=False,
        )
        truncated = store.truncate_changelog("- item line\n" * 400)
        assert len(truncated.encode("utf-8")) <= store.MAX_CHANGELOG_BYTES
        assert "truncated" in truncated

        # local builds both executable driver (host target) and data theme ("any")
        local_dir = Path(tmp) / "local"
        run(root, "local", str(local_dir))
        local_idx = json.loads((local_dir / "steve-store.json").read_text())
        by_id = {p["id"]: p for p in local_idx["plugins"]}
        assert "any" in by_id["ocean"]["versions"][0]["artifacts"]
        assert "any" not in by_id["s3-backup"]["versions"][0]["artifacts"]


def test_lint() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "library"
        init_library(root)

        run(root, "lint", "--pr-title", "feat(openlark): support streaming")
        run(root, "lint", "--pr-title", "fix(openlark)!: reject invalid token")
        run(root, "lint", "--pr-title", "ci: update workflow")
        run(root, "lint", "--pr-title", "openlark: missing type", ok=False)
        run(root, "lint", "--pr-title", "unknown(openlark): bad type", ok=False)

        body = Path(tmp) / "body.md"
        body.write_text("Summary\n\nUpgrade: Restart gateway first.\n\n```\nUpgrade:\n```\n")
        run(root, "lint", "--pr-title", "feat(openlark): new mode", "--pr-body", str(body))

        body.write_text("Summary\n\nUpgrade:\n")
        assert "empty Upgrade:" in run(root, "lint", "--pr-title", "feat(openlark): x", "--pr-body", str(body), ok=False)

        body.write_text("Summary\n\nBREAKING CHANGE:\n")
        assert "empty BREAKING CHANGE:" in run(
            root, "lint", "--pr-title", "fix(openlark): x", "--pr-body", str(body), ok=False
        )

        event = Path(tmp) / "event.json"
        event.write_text(json.dumps({"pull_request": {"number": 5, "title": "perf(openlark): faster reads", "body": ""}}))
        run(root, "lint", "--github-event", str(event))
        event.write_text(json.dumps({"pull_request": {"number": 5, "title": "bad title", "body": ""}}))
        run(root, "lint", "--github-event", str(event), ok=False)


def test_plan_git_semver_v2() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "library"
        init_library(root)
        git(root, "init", "-b", "main")

        def make_plugin(pid: str, cargo: bool = False) -> Path:
            d = root / "plugins" / pid
            d.mkdir(parents=True, exist_ok=True)
            (d / "plugin.json").write_text(json.dumps(provider_manifest(pid)))
            (d / "package.sh").write_text("#!/bin/sh\n")
            if cargo:
                (d / "Cargo.toml").write_text(f'[package]\nname = "{pid}"\nversion = "0.0.0-dev"\n')
            return d

        echo_dir = make_plugin("echo")
        git(root, "add", "-A")
        git(root, "commit", "-m", "feat(echo): add echo plugin (#1)")

        # initial release -> 0.1.0
        plan = json.loads(run(root, "plan"))
        assert len(plan) == 1
        assert plan[0]["id"] == "echo" and plan[0]["version"] == "0.1.0" and plan[0]["bump"] == "initial"
        assert "### Features" in plan[0]["changelog"] and "(#1)" in plan[0]["changelog"]

        art = {"aarch64-apple-darwin": {"url": "https://example.org/echo.tar.gz", "sha256": "a" * 64, "size_bytes": 512}}

        def mark_released(pid: str, version: str) -> None:
            git(root, "tag", f"{pid}-v{version}")
            idx = json.loads((root / "steve-store.json").read_text())
            m = json.loads((root / "plugins" / pid / "plugin.json").read_text())
            entry = index_plugin_entry(m, version, art)
            idx["plugins"] = sorted([p for p in idx["plugins"] if p["id"] != pid] + [entry], key=lambda p: p["id"])
            (root / "steve-store.json").write_text(json.dumps(idx))

        mark_released("echo", "0.1.0")
        git(root, "add", "steve-store.json")
        git(root, "commit", "-m", "chore(index): release echo 0.1.0 [skip ci]")
        assert json.loads(run(root, "plan")) == []

        # non-plugin commit does not trigger release
        (root / "README.md").write_text("hello\n")
        git(root, "add", "README.md")
        git(root, "commit", "-m", "docs: add readme")
        assert json.loads(run(root, "plan")) == []

        # fix / perf -> patch (0.1.1)
        (echo_dir / "notes.txt").write_text("v1\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "fix(echo): fix reconnect (#2)")
        (echo_dir / "notes.txt").write_text("v2\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "perf(echo): batch reads (#3)")
        plan = json.loads(run(root, "plan"))
        assert plan[0]["version"] == "0.1.1" and plan[0]["bump"] == "patch"
        assert "### Fixes" in plan[0]["changelog"] and "### Performance" in plan[0]["changelog"]
        mark_released("echo", "0.1.1")

        # feat -> minor (0.2.0)
        (echo_dir / "notes.txt").write_text("v3\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "feat(echo): add thread sync (#4)")
        plan = json.loads(run(root, "plan"))
        assert plan[0]["version"] == "0.2.0" and plan[0]["bump"] == "minor"
        mark_released("echo", "0.2.0")

        # breaking under 0.x -> minor (0.3.0), with Before upgrading notice
        (echo_dir / "notes.txt").write_text("v4\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "fix(echo)!: drop legacy option (#5)\n\nBREAKING CHANGE: Remove legacy option.")
        plan = json.loads(run(root, "plan"))
        assert plan[0]["version"] == "0.3.0" and plan[0]["bump"] == "minor"
        assert "### Before upgrading" in plan[0]["changelog"]
        assert "Remove legacy option." in plan[0]["changelog"]
        mark_released("echo", "0.3.0")

        # Upgrade: trailer -> minor (0.4.0)
        (echo_dir / "notes.txt").write_text("v5\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "chore(echo): switch protocol\n\nUpgrade: Update upstream gateway first.")
        plan = json.loads(run(root, "plan"))
        assert plan[0]["version"] == "0.4.0" and plan[0]["bump"] == "minor"
        assert "Update upstream gateway first." in plan[0]["changelog"]

        # breaking on >= 1.0 -> major (2.0.0)
        mark_released("echo", "1.0.0")
        (echo_dir / "notes.txt").write_text("v6\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "feat(echo)!: v2 contract (#6)")
        plan = json.loads(run(root, "plan"))
        assert plan[0]["version"] == "2.0.0" and plan[0]["bump"] == "major"
        mark_released("echo", "2.0.0")

        # legacy non-CC commit (like historical PRs) still plans cleanly as patch
        (echo_dir / "notes.txt").write_text("v7\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "echo: legacy title without type")
        plan = json.loads(run(root, "plan"))
        assert plan[0]["version"] == "2.0.1" and plan[0]["bump"] == "patch"
        assert "### Other changes" in plan[0]["changelog"]
        mark_released("echo", "2.0.1")

        # lint --range validates branch commits
        run(root, "lint", "--range", "echo-v0.1.1..echo-v0.2.0")
        run(root, "lint", "--range", "echo-v2.0.0..echo-v2.0.1", ok=False)

        # shallow-clone guard: missing tag when steve-store.json already has a higher latest fails loudly
        idx = json.loads((root / "steve-store.json").read_text())
        idx["plugins"][0]["latest"] = "9.9.9"
        idx["plugins"][0]["versions"][0]["version"] = "9.9.9"
        (root / "steve-store.json").write_text(json.dumps(idx))
        assert "missing tag echo-v9.9.9" in run(root, "plan", ok=False)


def test_extract_release_note_and_trailers() -> None:
    assert store.extract_release_note("") is None
    assert store.extract_release_note("## Summary\n\nNo release note here.\n") is None

    assert (
        store.extract_release_note("<!--\n## Release note\nNot active\n-->\n\n## Summary\nRefactor only.\n") is None
    )

    body = (
        "## Summary\n\n"
        "```markdown\n"
        "## Release note\n"
        "Ignored inside fence before real section\n"
        "```\n\n"
        "## Release notes\n"
        "<!-- single-line template hint -->\n\n\n"
        "First user-visible paragraph.\n\n"
        "<!--\n"
        "---\n"
        "## Fake heading inside comment\n"
        "-->\n\n"
        "Upgrade: Update openlark-gateway first.\n"
        "  Ensure /healthz returns 200.\n"
        "BREAKING CHANGE: Drop legacy flag.\n\n\n"
        "   \n"
        "```markdown\n"
        "<!-- keep comment in fence -->\n"
        "Upgrade: keep trailer in fence\n"
        "---\n"
        "## Keep heading in fence\n\n\n"
        "Keep double blank line in fence\n"
        "```\n\n"
        "~~~text\n"
        "---\n"
        "BREAKING-CHANGE: keep in tilde fence\n"
        "~~~\n\n\n"
        "Second paragraph <!-- inline -->kept.\n\n"
        "---\n"
        "🤖 Generated with [Claude Code](https://claude.com/claude-code)\n"
    )
    extracted = store.extract_release_note(body)
    expected = (
        "First user-visible paragraph.\n\n"
        "```markdown\n"
        "<!-- keep comment in fence -->\n"
        "Upgrade: keep trailer in fence\n"
        "---\n"
        "## Keep heading in fence\n\n\n"
        "Keep double blank line in fence\n"
        "```\n\n"
        "~~~text\n"
        "---\n"
        "BREAKING-CHANGE: keep in tilde fence\n"
        "~~~\n\n"
        "Second paragraph kept."
    )
    assert extracted == expected, f"got:\n{extracted!r}\nexpected:\n{expected!r}"

    upgrades, breaking = store.parse_trailers(body, validate=True)
    assert upgrades == ["Update openlark-gateway first.\nEnsure /healthz returns 200."], upgrades
    assert breaking == ["Drop legacy flag."], breaking

    assert store.extract_release_note("## Release note\n\nKept.\n\n### Testing\nDropped.\n") == "Kept."
    assert store.extract_release_note("## Release note\n\nKept.\n\n  ----  \nFooter.\n") == "Kept."

    only_noise = (
        "## Release note\n\n"
        "<!-- nothing user-facing -->\n\n"
        "Upgrade: Restart gateway.\n\n"
        "---\n"
        "Footer\n"
    )
    assert store.extract_release_note(only_noise) is None


def test_plan_resume_self_heal() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "library"
        init_library(root)
        git(root, "init", "-b", "main")
        art = {"aarch64-apple-darwin": {"url": "https://example.org/a.tar.gz", "sha256": "b" * 64, "size_bytes": 512}}

        def make_plugin(pid: str) -> Path:
            d = root / "plugins" / pid
            d.mkdir(parents=True, exist_ok=True)
            (d / "plugin.json").write_text(json.dumps(provider_manifest(pid)))
            (d / "package.sh").write_text("#!/bin/sh\n")
            return d

        def set_index_version(pid: str, version: str) -> None:
            idx = json.loads((root / "steve-store.json").read_text())
            m = json.loads((root / "plugins" / pid / "plugin.json").read_text())
            entry = index_plugin_entry(m, version, art)
            idx["plugins"] = sorted([p for p in idx["plugins"] if p["id"] != pid] + [entry], key=lambda p: p["id"])
            (root / "steve-store.json").write_text(json.dumps(idx))

        # 1. Initial release tagged but steve-store.json never updated -> resume 0.1.0 (not 0.1.1).
        echo_dir = make_plugin("echo")
        git(root, "add", "-A")
        git(root, "commit", "-m", "feat(echo): initial echo (#1)")
        git(root, "tag", "echo-v0.1.0")
        plan = json.loads(run(root, "plan"))
        assert len(plan) == 1
        assert (plan[0]["id"], plan[0]["version"], plan[0]["previous"], plan[0]["bump"]) == (
            "echo",
            "0.1.0",
            None,
            "resume",
        ), plan
        assert "initial echo (#1)" in plan[0]["changelog"]
        assert len(plan[0]["commits"]) == 1

        set_index_version("echo", "0.1.0")
        assert json.loads(run(root, "plan")) == []

        # 2. Subsequent release tagged (0.2.0) while index still on 0.1.0, even after an unrelated commit -> resume 0.2.0.
        (echo_dir / "main.txt").write_text("v2\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "feat(echo): add streaming (#2)\n\nUpgrade: Restart gateway first.")
        git(root, "tag", "echo-v0.2.0")
        (root / "README.md").write_text("docs after tag\n")
        git(root, "add", "README.md")
        git(root, "commit", "-m", "docs: update readme")

        plan = json.loads(run(root, "plan"))
        assert len(plan) == 1
        assert (plan[0]["id"], plan[0]["version"], plan[0]["previous"], plan[0]["bump"]) == (
            "echo",
            "0.2.0",
            "0.1.0",
            "resume",
        ), plan
        assert "### Before upgrading" in plan[0]["changelog"]
        assert "Restart gateway first." in plan[0]["changelog"]
        assert "add streaming (#2)" in plan[0]["changelog"]

        set_index_version("echo", "0.2.0")
        assert json.loads(run(root, "plan")) == []

        # 3. Tag ahead of index WITH a new plugin commit after tag -> normal bump (0.3.1), not resume.
        (echo_dir / "main.txt").write_text("v3\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "feat(echo): add v3 (#3)")
        git(root, "tag", "echo-v0.3.0")
        (echo_dir / "main.txt").write_text("v3.1\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "fix(echo): hotfix after tag (#4)")
        plan = json.loads(run(root, "plan"))
        assert (plan[0]["id"], plan[0]["version"], plan[0]["previous"], plan[0]["bump"]) == (
            "echo",
            "0.3.1",
            "0.3.0",
            "patch",
        ), plan
        git(root, "tag", "echo-v0.3.1")
        set_index_version("echo", "0.3.1")
        assert json.loads(run(root, "plan")) == []


def test_plan_github_api_mock() -> None:
    prs: dict[int, dict] = {}
    requested_urls: list[str] = []

    class FakeResponse:
        def __init__(self, payload: dict) -> None:
            self._data = json.dumps(payload).encode("utf-8")

        def read(self) -> bytes:
            return self._data

        def __enter__(self) -> "FakeResponse":
            return self

        def __exit__(self, *args) -> None:
            return None

    def fake_urlopen(req, timeout: int = 30) -> FakeResponse:
        assert req.get_header("Authorization") == "Bearer fake-token", req.headers
        assert req.get_header("Accept") == "application/vnd.github+json", req.headers
        requested_urls.append(req.full_url)
        prefix = "https://api.example.invalid/repos/Infranite/test-ext/pulls/"
        assert req.full_url.startswith(prefix), req.full_url
        num = int(req.full_url[len(prefix) :])
        if num in prs:
            return FakeResponse(prs[num])
        raise urllib.error.HTTPError(req.full_url, 404, "Not Found", {}, io.BytesIO(b""))

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "library"
        init_library(root)
        git(root, "init", "-b", "main")
        art = {"aarch64-apple-darwin": {"url": "https://example.org/echo.tar.gz", "sha256": "c" * 64, "size_bytes": 512}}

        d = root / "plugins/echo"
        d.mkdir(parents=True)
        m = provider_manifest("echo")
        (d / "plugin.json").write_text(json.dumps(m))
        (d / "package.sh").write_text("#!/bin/sh\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "feat(echo): initial (#1)")
        git(root, "tag", "echo-v0.1.0")
        idx = json.loads((root / "steve-store.json").read_text())
        idx["plugins"] = [index_plugin_entry(m, "0.1.0", art)]
        (root / "steve-store.json").write_text(json.dumps(idx))
        git(root, "add", "steve-store.json")
        git(root, "commit", "-m", "chore(index): release echo 0.1.0 [skip ci]")

        # Merge commit for PR #13
        git(root, "checkout", "-b", "feat/pr13")
        (d / "feature.txt").write_text("pr13\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "wip branch commit without trailers")
        git(root, "checkout", "main")
        git(
            root,
            "merge",
            "--no-ff",
            "feat/pr13",
            "-m",
            "Merge pull request #13 from Infranite/feat/pr13\n\nci(release): placeholder title",
        )

        # Squash commit for PR #14
        (d / "fix.txt").write_text("pr14\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "fix(echo): trim whitespace (#14)")
        squash_sha = git(root, "rev-parse", "HEAD")

        # Squash commit referencing missing PR #99
        (d / "fallback.txt").write_text("pr99\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "fix(echo): fallback when pr missing (#99)")

        prs[13] = {
            "number": 13,
            "title": "ci(release): derive plugin versions automatically",
            "body": (
                "## Summary\nInternal details.\n\n"
                "## Release note\n"
                "<!-- remove template hint -->\n\n"
                "Automatic SemVer releases are now enabled.\n\n"
                "Upgrade: Upgrade openlark-gateway before installing this release.\n\n\n"
                "```\n"
                "Upgrade: example inside fence\n"
                "---\n"
                "```\n\n"
                "---\n"
                "🤖 Generated with [Claude Code](https://claude.com/claude-code)\n"
            ),
        }
        prs[14] = {
            "number": 14,
            "title": "fix(echo): trim trailing whitespace",
            "merge_commit_sha": squash_sha,
            "body": "## Release note\n\nTrailing whitespace is now trimmed cleanly.\n\n---\nSigned off by bot\n",
        }

        env_patch = {
            "GITHUB_REPOSITORY": "Infranite/test-ext",
            "GITHUB_API_URL": "https://api.example.invalid",
            "GITHUB_TOKEN": "fake-token",
        }
        with (
            mock.patch.multiple(store, ROOT=root, INDEX=root / "steve-store.json", PLUGINS=root / "plugins"),
            mock.patch.dict(os.environ, env_patch, clear=False),
            mock.patch.object(store.urllib.request, "urlopen", side_effect=fake_urlopen),
        ):
            plan = store.plan_releases("HEAD", use_github=True)
            assert len(plan) == 1
            item = plan[0]
            assert (item["id"], item["version"], item["previous"], item["bump"]) == (
                "echo",
                "0.2.0",
                "0.1.0",
                "minor",
            ), item
            cl = item["changelog"]
            assert "### Before upgrading" in cl, cl
            assert "Upgrade openlark-gateway before installing this release. (#13)" in cl, cl
            assert "Automatic SemVer releases are now enabled." in cl, cl
            assert "Upgrade: example inside fence" in cl, cl
            assert "Trailing whitespace is now trimmed cleanly." in cl, cl
            assert "fallback when pr missing (#99)" in cl, cl
            assert "Claude Code" not in cl, cl
            assert "Signed off by bot" not in cl, cl
            assert "remove template hint" not in cl, cl
            assert "\n\n\n" not in cl, cl
            assert len(requested_urls) == 3, requested_urls

            git(root, "tag", "echo-v0.2.0")
            resumed = store.plan_releases("HEAD", use_github=True)
            assert len(resumed) == 1
            assert resumed[0]["version"] == "0.2.0" and resumed[0]["bump"] == "resume"
            assert resumed[0]["changelog"] == cl


def main() -> None:
    test_v2_manifest_package_index_versions_and_local()
    test_driver_theme_cargo_and_changelog_limits()
    test_lint()
    test_extract_release_note_and_trailers()
    test_plan_git_semver_v2()
    test_plan_resume_self_heal()
    test_plan_github_api_mock()
    print("store.py: ok")


if __name__ == "__main__":
    main()
