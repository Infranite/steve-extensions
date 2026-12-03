# openlark: Feishu / Lark unified provider (as you)

`steve-plugin-openlark` is a unified [Steve](https://github.com/Infranite/steve) `provider` plugin (`protocol: 2`) that lets a Steve Hub interact with Feishu / Lark as the signed-in person (not a bot) through a single `openlark-gateway` connection.

One process and one gateway connection serve all coexisting profiles:

- **IM (`channel.v2`)** — real-time messages, edits, recalls, reactions, system notices, rich text (`post`), read-only inbound cards (`card_raw.v1`), attachments, time-anchored history, bounded organization directory sync (`directory.*`), conservative tenant classification (`TenantInfo`: `Enterprise` only on verified corporate email domain, `Unknown` otherwise), four-tier sender name fallback (`NameResolutionSource` + persistent `name-book.json`), persistent 1,024-entry SHA-256 inbound dedup (`inbound-dedup-v2.json`), `230011` withdrawn-root mapping via `ErrorData.lark_code`, and per-account transient failure circuit breaker. Interactive card callbacks (`interactivity`) and Bot-mode `live_turn` (`turns.*`) are not supported by user-mode `openlark-gateway` (`identities: ["self"]`) and are honestly reported as `ModeUnsupported`.
- **Calendar (`calendar.v1`)** — `cal.calendars.list`, `cal.events.list`, `cal.events.get` over `profile.call`.
- **Workspace ops (`workspace_ops.v1`)** — 57 read-only operations across search, docs/wiki/drive, tasks, meetings/minutes, approvals, mail, OKR, and org/teams over `profile.call`.

All Feishu-specific mapping (corporate-domain tenant detection, emoji keys, rich-text `post` / `@_user_N` mention resolution, 4-tier sender display-name fallback, read-only inbound card extraction, structured `system_type` notice classification, human/bot member counts, and gateway error taxonomy) lives inside this plugin so Steve Hub and the Web UI stay platform-agnostic.

## Multi-Account Isolation & Companion Gateway Scope

One installed `openlark` plugin binary supports **N independent accounts** simultaneously. Each connected account is uniquely and deterministically identified by `(plugin_id, account_mode, realm, self_principal.id)` (`ChannelHello::account_identity_key()`), so rotating credentials or reinstalling the plugin rebinds the same account and preserves Hub channel/space settings. Each account instance runs in its own isolated `STEVE_PLUGIN_DATA` directory (`state.json`, `idempotency-v2.json`, `name-book.json`, `inbound-dedup.json`).

This public repository distributes the open-source plugin without bundling any private gateway binary (`gateway_url` + `gateway_token`). Private plugin-store distributions that bundle `openlark-gateway` as a managed companion daemon MUST declare `"companion": { ..., "scope": "per_instance" }` (with an HTTP loopback health check) so every connected account gets its own isolated companion gateway process and state directory. When `gateway_url` is omitted or blank, the plugin reads the Hub-injected `STEVE_PLUGIN_COMPANION_ENDPOINT` (`http://127.0.0.1:<port>`) from Steve's companion contract (and falls back to `STEVE_PLUGIN_COMPANION_TOKEN_FILE` only when `gateway_token` is also omitted and the companion endpoint is in use); an explicit `gateway_url` always takes precedence, and missing both fails closed at startup.

## Transport & Startup

The plugin supports two Hub transports:

1. **Managed Unix Domain Socket (`channel.v2` default)** — speaks NDJSON JSON-RPC 2.0 + `SMV2` binary media over `STEVE_PLUGIN_SOCK` (`0600` permissions), receiving configuration and secrets in memory over `stdin` (`StartupBootstrap`, zero plaintext secret files on disk) or via `STEVE_PLUGIN_CONFIG` (including fd pipes such as `/dev/fd/3`).
2. **Loopback WebSocket + HTTP `/v2/media`** — serves `ws://127.0.0.1:<port>/ws` and `http://127.0.0.1:<port>/v2/media` using `STEVE_PLUGIN_LISTEN` and `STEVE_PLUGIN_TOKEN_FILE` (strictly loopback-only without TLS), suitable for standalone runs and `steve-channel-conformance --ws` smoke checks.

| Variable | Flag | Description |
|---|---|---|
| `STEVE_PLUGIN_SOCK` | `--unix-sock` | Unix Domain Socket path for NDJSON + `SMV2` media. |
| `STEVE_PLUGIN_LISTEN` | `--listen` | Loopback address `127.0.0.1:<port>` (or `[::1]:<port>`) for WS + `/v2/media`. |
| `STEVE_PLUGIN_TOKEN_FILE` | `--token-file` | Bearer token file (16–4096 printable ASCII chars) when using `--listen`. |
| `STEVE_PLUGIN_CONFIG` | `--config` | JSON file or pipe holding `gateway_url` (optional when a bundled companion endpoint is injected) and `gateway_token`. |
| `STEVE_PLUGIN_COMPANION_ENDPOINT` | `--companion-endpoint` | Optional Hub-injected loopback companion endpoint (`http://127.0.0.1:<port>`) used when `gateway_url` is unset. |
| `STEVE_PLUGIN_COMPANION_TOKEN_FILE` | `--companion-token-file` | Optional Hub-injected pipe/file (`/dev/fd/5`) holding the internal companion token; used only with `STEVE_PLUGIN_COMPANION_ENDPOINT` when `gateway_token` is unset. |
| `STEVE_PLUGIN_DATA` | `--data` | Directory for durable plugin state (`state.json`, `idempotency-v2.json`, `name-book.json`, `inbound-dedup.json`). |
| `STEVE_PLUGIN_BOOTSTRAP_STDIN` | `--bootstrap-stdin` | Read a single `StartupBootstrap` JSON line from stdin and exit on stdin EOF. |
| `STEVE_PLUGIN_SUPERVISED` | `--supervised` | Exit cleanly when stdin reaches EOF (Hub process watchdog). |

## Capability Honesty

Every capability in `ChannelHello.capabilities` and every profile in `ChannelHello.profiles` is gated dynamically by `gateway.features ∩ credential.scopes ∩ write_mode ∩ enabled_capabilities`. Unsupported operations reject with typed `ChannelErrorCode::CapabilityUnsupported` or `WriteForbidden` without side effects.

## Tests & Conformance

```bash
cd plugins/openlark
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

Tests run hermetically against an in-process mock `openlark-gateway` (zero real Feishu traffic or private infrastructure) and execute the full `steve-channel-conformance` suite (in-process, over Unix socket / WS wire, and via the standalone `steve-channel-conformance` CLI).
