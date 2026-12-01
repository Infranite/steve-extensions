# Steve extensions

The official plugin library of [Steve](https://github.com/Infranite/steve): plugins that are not part of a default Steve installation live here.

A plugin is a separate program. It never links into the Hub: it runs as its own process and talks to the Hub through one of Steve's documented contracts, so a plugin that crashes or is removed leaves the Hub as it was.

## Installing a plugin

In Steve, open **Plugins**. This library is listed on a new installation; the instance's owner reads it, installs a plugin, and anyone signed in can then connect it with their own settings. To add the library by hand, enter `Infranite/steve-extensions`.

Installing a plugin runs its program as the Hub's user. What is installed is the archive whose sha256 [`steve-store.json`](steve-store.json) names, built by this repository's release workflow from the source under `plugins/`.

## Plugins

| Plugin | Kind | What it does |
|---|---|---|
| [`openlark`](plugins/openlark) | provider | Unified Feishu / Lark provider (IM `channel.v2`, Calendar `calendar.v1`, and read-only multi-domain workplace ops) running as you through a single openlark-gateway connection. |

## Layout

```
steve-store.json           the v2 index (`store: 2`) Steve reads: plugins, recent versions, changelogs, and archives
plugins/<id>/              one plugin
  plugin.json              static metadata for the index (no version, versions, released_at, changelog, or artifacts)
  package.sh               builds it for $TARGET with $VERSION/$STEVE_PLUGIN_VERSION under $STAGE
  test.sh                  optional: its tests, run by CI
tools/store.py             checks manifests, lints commits, plans releases, packs archives, writes the v2 index
```

The index format and what a plugin of each kind (`provider`, `driver`, `theme`) has to implement are specified in Steve's [deployment guide](https://github.com/Infranite/steve/blob/main/docs/deployment.md#plugins).

## Adding or changing a plugin

1. Put the plugin in `plugins/<id>/` with a `plugin.json` (do not set `version`, `latest`, `versions`, `changelog`, or `artifacts`; they are derived automatically at release time):

   ```json
   {
     "id": "example",
     "kind": "provider",
     "platform": "example",
     "platform_name": {"en": "Example Chat", "zh-CN": "示例聊天"},
     "identities": ["self"],
     "name": "Example",
     "summary": {"en": "What it does", "zh-CN": "它做什么"},
     "capabilities": [
       {"id": "im.receive", "risk": "read"},
       {"id": "im.send", "risk": "act_as_user"}
     ],
     "homepage": "https://github.com/Infranite/steve-extensions/tree/main/plugins/example",
     "revoke_hint": "example-gateway cred revoke <id>",
     "protocol": 2,
     "entry": "bin/example",
     "config": [
       {"key": "address", "label": "Service address", "hint": "wss://…", "required": true, "secret": false},
       {"key": "token", "label": "Access token", "required": true, "secret": true}
     ]
   }
   ```

   Plugins that bundle a Hub-managed upstream daemon inside the same archive may also declare an optional `companion` block (`id`, `entry`, `args`, `scope`, `health`, `config`); `store.py package` verifies both `entry` and `companion.entry` are executable in `$STAGE`. Keep proprietary upstream daemons out of this public repository and publish bundled builds in a private plugin library instead.

   For Rust plugins, keep `version = "0.0.0-dev"` in `Cargo.toml` and read the injected release version from `option_env!("STEVE_PLUGIN_VERSION")`.

2. Add a `package.sh` that builds for `$TARGET` (a Rust target triple) with `$VERSION` / `$STEVE_PLUGIN_VERSION` and leaves the archive's files, the `entry` among them, under `$STAGE`. Only regular files and directories go into an archive.
3. Check it and try it in a Steve of your own:

   ```sh
   python3 tools/store.py check
   python3 tools/store.py local /absolute/path/to/a/directory
   ```

   `local` builds every plugin for this machine and writes a directory library there; add that directory on Steve's Plugins page and install from it.

## Releasing

Merging any change under `plugins/**` to `main` releases the affected plugin automatically. Versions and changelogs are derived from [Conventional Commits](https://www.conventionalcommits.org/) since the plugin's last `<id>-v<version>` tag (never hand-edited in `plugin.json` or `Cargo.toml`):

- `!` or `BREAKING CHANGE:` — bumps **MINOR** while on `0.x`, **MAJOR** from `1.0` onward
- `feat` or an `Upgrade:` trailer — bumps **MINOR**
- `fix`, `perf`, or other changes under the plugin directory — bumps **PATCH**
- Plugins produced from the same Cargo package are released together at the same version

The release workflow runs tests, builds the archive for each target Steve is released for (`aarch64-apple-darwin`, `x86_64-unknown-linux-gnu`), publishes them with `SHA256SUMS` and generated release notes as the GitHub release `<id>-v<version>`, and then commits the updated entry and changelog to `steve-store.json`. Hubs offer the update the next time their owner reads the library.

`steve-store.json` is written by that workflow; do not edit a plugin's entry by hand.

## License

MIT, see [LICENSE](LICENSE).
