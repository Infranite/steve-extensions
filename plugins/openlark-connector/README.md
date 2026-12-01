# Feishu / Lark (Connector) — Steve Connector Plugin

[Steve](https://github.com/Infranite/steve) connector plugin (`kind: "connector"`, Connector v2) for Feishu / Lark via [`openlark-gateway`](../openlark/README.md).

This plugin runs side by side with the [`openlark`](../openlark/README.md) IM channel plugin against the same gateway:

- **`openlark` (`kind: "channel"`)** owns IM chats, messages, threads, and automatic gap backfill on realm `lark-<tenant>`.
- **`openlark-connector` (`kind: "connector"`)** announces Connector v2 (`version: 2`) on an isolated realm `lark-conn-<tenant>` with the `calendar.v1` profile (`cal.calendars.list`, `cal.events.list`, `cal.events.get`) and calendar non-IM event feed (`calendar.event.upsert`, `calendar.event.delete`, `calendar.event.rsvp`, `calendar.sync`, `calendar.reminder`).

## Gateway Credential Scope

Create a gateway credential (`openlark-gateway cred create`) with `calendar.read` to enable `calendar.v1` calendar syncing and calendar change events. The plugin shares the same `gateway_url` and `gateway_token` configuration shape as `openlark` and can share the same gateway instance.

## License

GPL-3.0-or-later (see [../../LICENSE](../../LICENSE)).
