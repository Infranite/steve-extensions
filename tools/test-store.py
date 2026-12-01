#!/usr/bin/env python3
"""store.py contract tests: manifests, Cargo placeholders, Conventional Commits linting,
git-based release planning (including shared Cargo packages), archives, and index writing."""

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
    (root / "steve-store.json").write_text(json.dumps({"store": 1, "name": "Test", "plugins": []}))


def test_manifest_package_index_and_local() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "library"
        init_library(root)
        plugin = root / "plugins/echo"
        plugin.mkdir(parents=True)
        manifest = {
            "id": "echo",
            "name": {"en": "Echo", "zh-CN": "回声"},
            "summary": "Says it back",
            "kind": "channel",
            "contract": 1,
            "entry": "bin/echo",
            "config": [{"key": "address", "label": "Address"}, {"key": "token", "label": "Token", "secret": True}],
        }
        (plugin / "plugin.json").write_text(json.dumps(manifest))
        (plugin / "package.sh").write_text(
            'set -eu\nmkdir -p "$STAGE/bin"\n'
            'printf \'#!/bin/sh\\necho %s %s %s\\n\' "$TARGET" "$VERSION" "$STEVE_PLUGIN_VERSION" > "$STAGE/bin/echo"\n'
            'chmod +x "$STAGE/bin/echo"\necho notes > "$STAGE/README"\n'
        )

        assert "1 plugin(s), 0 released" in run(root, "check")

        # deterministic archives, 755/644 modes only, VERSION and STEVE_PLUGIN_VERSION injected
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
        assert modes == {"README": (0o644, True), "bin": (0o755, False), "bin/echo": (0o755, True)}, modes
        assert "aarch64-apple-darwin 0.1.0 0.1.0" in script, script

        # index requires https:// base and all archives; writes version + changelog + artifacts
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
            "--changelog-file",
            str(notes),
        )
        entry = json.loads((root / "steve-store.json").read_text())["plugins"][0]
        assert entry["version"] == "0.1.0" and entry["config"] == manifest["config"]
        assert entry["changelog"] == "### Features\n\n- Initial release (#1)"
        mac = entry["artifacts"]["aarch64-apple-darwin"]
        assert mac == {"url": f"{base}/{one.name}", "sha256": hashlib.sha256(first).hexdigest()}, mac
        assert sorted(entry["artifacts"]) == ["aarch64-apple-darwin", "x86_64-unknown-linux-gnu"]
        assert "1 plugin(s), 1 released" in run(root, "check")

        # local directory library works without git and uses relative URLs
        out = Path(tmp) / "local"
        run(root, "local", str(out), "--target", "x86_64-unknown-linux-gnu")
        local = json.loads((out / "steve-store.json").read_text())
        artifact = local["plugins"][0]["artifacts"]["x86_64-unknown-linux-gnu"]
        assert artifact["url"] == "dist/echo-0.1.0-x86_64-unknown-linux-gnu.tar.gz"
        assert hashlib.sha256((out / artifact["url"]).read_bytes()).hexdigest() == artifact["sha256"]

        # connector contract 1 valid; contract 2 refused
        (plugin / "plugin.json").write_text(json.dumps({**manifest, "kind": "connector", "contract": 1}))
        run(root, "check")
        (plugin / "plugin.json").write_text(json.dumps({**manifest, "kind": "connector", "contract": 2}))
        assert "contract" in run(root, "check", ok=False)

        # refused manifest fields: hand-written version, artifacts, changelog, mismatched id, bad kind/entry
        for change, said in [
            ({"version": "0.1.0"}, "remove it from plugin.json"),
            ({"id": "other"}, "the directory is"),
            ({"artifacts": {}}, "not part of a manifest"),
            ({"changelog": "hi"}, "not part of a manifest"),
            ({"kind": "tool"}, "kind is one of"),
            ({"entry": "../echo"}, "entry is a path inside"),
        ]:
            (plugin / "plugin.json").write_text(json.dumps({**manifest, **change}))
            assert said in run(root, "check", ok=False), change

        (plugin / "plugin.json").write_text(json.dumps({**manifest, "entry": "bin/other"}))
        assert "left no executable" in run(
            root, "package", "echo", "--version", "0.1.0", "--target", "t", "--out", str(dist), ok=False
        )
        (plugin / "plugin.json").write_text(json.dumps(manifest))
        with (plugin / "package.sh").open("a") as f:
            f.write('ln -s /bin/sh "$STAGE/bin/sh"\n')
        assert "regular files and directories only" in run(
            root, "package", "echo", "--version", "0.1.0", "--target", "t", "--out", str(dist), ok=False
        )


def test_cargo_placeholder_and_shared_version_check() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "library"
        init_library(root)

        ch_dir = root / "plugins/openlark"
        conn_dir = root / "plugins/openlark-connector"
        ch_dir.mkdir(parents=True)
        conn_dir.mkdir(parents=True)
        (ch_dir / "package.sh").write_text("#!/bin/sh\n")
        (conn_dir / "package.sh").write_text("#!/bin/sh\n")
        (ch_dir / "Cargo.toml").write_text('[package]\nname = "steve-plugin-openlark"\nversion = "0.0.0-dev"\n')

        ch_manifest = {
            "id": "openlark",
            "name": "OpenLark",
            "summary": "IM",
            "kind": "channel",
            "contract": 1,
            "entry": "bin/steve-plugin-openlark",
            "config": [],
        }
        conn_manifest = {
            "id": "openlark-connector",
            "name": "OpenLark Connector",
            "summary": "Cal",
            "kind": "connector",
            "contract": 1,
            "entry": "bin/steve-plugin-openlark-connector",
            "config": [],
        }
        (ch_dir / "plugin.json").write_text(json.dumps(ch_manifest))
        (conn_dir / "plugin.json").write_text(json.dumps(conn_manifest))
        assert "2 plugin(s), 0 released" in run(root, "check")

        # Cargo.toml must stay on 0.0.0-dev
        (ch_dir / "Cargo.toml").write_text('[package]\nname = "steve-plugin-openlark"\nversion = "0.1.4"\n')
        assert "0.0.0-dev" in run(root, "check", ok=False)
        (ch_dir / "Cargo.toml").write_text('[package]\nname = "steve-plugin-openlark"\nversion = "0.0.0-dev"\n')

        # shared Cargo plugins in steve-store.json must share the same version
        art = {"aarch64-apple-darwin": {"url": "https://example.org/a.tar.gz", "sha256": "0" * 64}}
        (root / "steve-store.json").write_text(
            json.dumps(
                {
                    "store": 1,
                    "name": "Test",
                    "plugins": [
                        {**ch_manifest, "version": "0.1.4", "artifacts": art},
                        {**conn_manifest, "version": "0.1.3", "artifacts": art},
                    ],
                }
            )
        )
        assert "same version" in run(root, "check", ok=False)

        (root / "steve-store.json").write_text(
            json.dumps(
                {
                    "store": 1,
                    "name": "Test",
                    "plugins": [
                        {**ch_manifest, "version": "0.1.4", "artifacts": art},
                        {**conn_manifest, "version": "0.1.4", "artifacts": art},
                    ],
                }
            )
        )
        assert "2 plugin(s), 2 released" in run(root, "check")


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


def test_plan_git_semver_and_shared_cargo() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "library"
        init_library(root)
        git(root, "init", "-b", "main")

        def make_plugin(pid: str, kind: str = "channel", cargo: bool = False) -> Path:
            d = root / "plugins" / pid
            d.mkdir(parents=True, exist_ok=True)
            (d / "plugin.json").write_text(
                json.dumps(
                    {
                        "id": pid,
                        "name": pid,
                        "summary": f"{pid} plugin",
                        "kind": kind,
                        "contract": 1,
                        "entry": f"bin/{pid}",
                        "config": [],
                    }
                )
            )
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

        # tag 0.1.0 and update index -> no pending release
        art = {"aarch64-apple-darwin": {"url": "https://example.org/echo.tar.gz", "sha256": "a" * 64}}

        def mark_released(pid: str, version: str) -> None:
            git(root, "tag", f"{pid}-v{version}")
            idx = json.loads((root / "steve-store.json").read_text())
            entry = {
                **json.loads((root / "plugins" / pid / "plugin.json").read_text()),
                "version": version,
                "artifacts": art,
            }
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

        # shared Cargo package: openlark + openlark-connector stay on the exact same version
        ol_dir = make_plugin("openlark", kind="channel", cargo=True)
        conn_dir = make_plugin("openlark-connector", kind="connector", cargo=False)
        git(root, "add", "-A")
        git(root, "commit", "-m", "feat(openlark): add openlark pair (#10)")
        mark_released("openlark", "0.1.3")
        mark_released("openlark-connector", "0.1.3")
        assert json.loads(run(root, "plan")) == []

        # touching only plugins/openlark/ releases BOTH at 0.1.4
        (ol_dir / "src.txt").write_text("fix\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "fix(openlark): fix shared parser (#11)")
        plan = json.loads(run(root, "plan"))
        assert [(p["id"], p["version"], p["bump"]) for p in plan] == [
            ("openlark", "0.1.4", "patch"),
            ("openlark-connector", "0.1.4", "patch"),
        ], plan
        mark_released("openlark", "0.1.4")
        mark_released("openlark-connector", "0.1.4")

        # touching only plugins/openlark-connector/ releases BOTH at 0.2.0
        (conn_dir / "README.md").write_text("new feature\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "feat(openlark-connector): add domain ops (#12)")
        plan = json.loads(run(root, "plan"))
        assert [(p["id"], p["version"], p["bump"]) for p in plan] == [
            ("openlark", "0.2.0", "minor"),
            ("openlark-connector", "0.2.0", "minor"),
        ], plan

        # shallow-clone guard: missing tag when steve-store.json already has a higher version fails loudly
        idx = json.loads((root / "steve-store.json").read_text())
        idx["plugins"][0]["version"] = "9.9.9"
        (root / "steve-store.json").write_text(json.dumps(idx))
        assert "missing tag echo-v9.9.9" in run(root, "plan", ok=False)


def test_extract_release_note_and_trailers() -> None:
    assert store.extract_release_note("") is None
    assert store.extract_release_note("## Summary\n\nNo release note here.\n") is None

    # Commented-out Release note heading is ignored.
    assert (
        store.extract_release_note("<!--\n## Release note\nNot active\n-->\n\n## Summary\nRefactor only.\n") is None
    )

    # Fenced code blocks, HTML comments, trailer stripping, blank-line collapsing, and `---` cutoff.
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

    # Adjacent Upgrade: and BREAKING CHANGE: both parse cleanly without swallowing each other.
    upgrades, breaking = store.parse_trailers(body, validate=True)
    assert upgrades == ["Update openlark-gateway first.\nEnsure /healthz returns 200."], upgrades
    assert breaking == ["Drop legacy flag."], breaking

    # Stops at next Markdown heading (any level) and at wider/indented `----` rules.
    assert store.extract_release_note("## Release note\n\nKept.\n\n### Testing\nDropped.\n") == "Kept."
    assert store.extract_release_note("## Release note\n\nKept.\n\n  ----  \nFooter.\n") == "Kept."

    # Section with only trailers, HTML comments, and blank lines yields None.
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
        art = {"aarch64-apple-darwin": {"url": "https://example.org/a.tar.gz", "sha256": "b" * 64}}

        def make_plugin(pid: str, kind: str = "channel", cargo: bool = False) -> Path:
            d = root / "plugins" / pid
            d.mkdir(parents=True, exist_ok=True)
            (d / "plugin.json").write_text(
                json.dumps(
                    {
                        "id": pid,
                        "name": pid,
                        "summary": f"{pid} plugin",
                        "kind": kind,
                        "contract": 1,
                        "entry": f"bin/{pid}",
                        "config": [],
                    }
                )
            )
            (d / "package.sh").write_text("#!/bin/sh\n")
            if cargo:
                (d / "Cargo.toml").write_text(f'[package]\nname = "{pid}"\nversion = "0.0.0-dev"\n')
            return d

        def set_index_version(pid: str, version: str) -> None:
            idx = json.loads((root / "steve-store.json").read_text())
            entry = {
                **json.loads((root / "plugins" / pid / "plugin.json").read_text()),
                "version": version,
                "artifacts": art,
            }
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

        # 2. Subsequent release tagged (0.2.0) while index still on 0.1.0, even after an unrelated commit -> resume 0.2.0
        #    preserving the exact 0.2.0 changelog (including Upgrade: notice).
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

        # 4. Shared Cargo pair half-published: openlark tagged 0.2.0, openlark-connector still at 0.1.3,
        #    index still at 0.1.3, no commits after openlark-v0.2.0 -> both resume at 0.2.0 (not bumped to 0.3.0!).
        ol_dir = make_plugin("openlark", kind="channel", cargo=True)
        make_plugin("openlark-connector", kind="connector", cargo=False)
        git(root, "add", "-A")
        git(root, "commit", "-m", "feat(openlark): add pair (#10)")
        git(root, "tag", "openlark-v0.1.3")
        git(root, "tag", "openlark-connector-v0.1.3")
        set_index_version("openlark", "0.1.3")
        set_index_version("openlark-connector", "0.1.3")
        assert json.loads(run(root, "plan")) == []

        (ol_dir / "src.txt").write_text("v0.2.0\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "feat(openlark): add history window (#11)")
        git(root, "tag", "openlark-v0.2.0")

        plan = json.loads(run(root, "plan"))
        assert [(p["id"], p["version"], p["previous"], p["bump"]) for p in plan] == [
            ("openlark", "0.2.0", "0.1.3", "resume"),
            ("openlark-connector", "0.2.0", "0.1.3", "resume"),
        ], plan
        assert all("add history window (#11)" in p["changelog"] for p in plan), plan

        # Once sibling tag is also present while index is still 0.1.3, still resumes cleanly at 0.2.0.
        git(root, "tag", "openlark-connector-v0.2.0")
        plan = json.loads(run(root, "plan"))
        assert [(p["id"], p["version"], p["previous"], p["bump"]) for p in plan] == [
            ("openlark", "0.2.0", "0.1.3", "resume"),
            ("openlark-connector", "0.2.0", "0.1.3", "resume"),
        ], plan

        set_index_version("openlark", "0.2.0")
        set_index_version("openlark-connector", "0.2.0")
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
        art = {"aarch64-apple-darwin": {"url": "https://example.org/echo.tar.gz", "sha256": "c" * 64}}

        d = root / "plugins/echo"
        d.mkdir(parents=True)
        (d / "plugin.json").write_text(
            json.dumps(
                {
                    "id": "echo",
                    "name": "Echo",
                    "summary": "Echo plugin",
                    "kind": "channel",
                    "contract": 1,
                    "entry": "bin/echo",
                    "config": [],
                }
            )
        )
        (d / "package.sh").write_text("#!/bin/sh\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "feat(echo): initial (#1)")
        git(root, "tag", "echo-v0.1.0")
        idx = json.loads((root / "steve-store.json").read_text())
        idx["plugins"] = [{**json.loads((d / "plugin.json").read_text()), "version": "0.1.0", "artifacts": art}]
        (root / "steve-store.json").write_text(json.dumps(idx))
        git(root, "add", "steve-store.json")
        git(root, "commit", "-m", "chore(index): release echo 0.1.0 [skip ci]")

        # Merge commit for PR #13: PR description carries Upgrade: + ## Release note + `---` signature.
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

        # Squash commit for PR #14 (matching merge_commit_sha -> uses live PR body).
        (d / "fix.txt").write_text("pr14\n")
        git(root, "add", "-A")
        git(root, "commit", "-m", "fix(echo): trim whitespace (#14)")
        squash_sha = git(root, "rev-parse", "HEAD")

        # Squash commit referencing missing PR #99 (HTTP 404 -> falls back cleanly to commit message).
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

            # Resume with use_github=True reproduces the exact same 0.2.0 changelog when tag exists ahead of index.
            git(root, "tag", "echo-v0.2.0")
            resumed = store.plan_releases("HEAD", use_github=True)
            assert len(resumed) == 1
            assert resumed[0]["version"] == "0.2.0" and resumed[0]["bump"] == "resume"
            assert resumed[0]["changelog"] == cl


def main() -> None:
    test_manifest_package_index_and_local()
    test_cargo_placeholder_and_shared_version_check()
    test_lint()
    test_extract_release_note_and_trailers()
    test_plan_git_semver_and_shared_cargo()
    test_plan_resume_self_heal()
    test_plan_github_api_mock()
    print("store.py: ok")


if __name__ == "__main__":
    main()
