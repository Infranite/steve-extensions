# Feishu / Lark (Connector) — Steve Connector Plugin

[Steve](https://github.com/Infranite/steve) connector plugin (`kind: "connector"`, Connector v2) for Feishu / Lark via [`openlark-gateway`](../openlark/README.md).

This plugin runs side by side with the [`openlark`](../openlark/README.md) IM channel plugin against the same gateway:

- **`openlark` (`kind: "channel"`)** owns IM chats, messages, threads, and automatic gap backfill on realm `lark-<tenant>`.
- **`openlark-connector` (`kind: "connector"`)** announces Connector v2 (`version: 2`, `write_policy: "forbidden"`) on an isolated realm `lark-conn-<tenant>` with the `calendar.v1` profile (`cal.calendars.list`, `cal.events.list`, `cal.events.get`), calendar non-IM event feed (`calendar.event.upsert`, `calendar.event.delete`, `calendar.event.rsvp`, `calendar.sync`, `calendar.reminder`), and 57 read-only operations across `search`, `docs`, `tasks`, `meetings`, `approval`, `mail`, `okr`, and `org`.

## Gateway Credential Scope

Create a gateway credential (`openlark-gateway cred create`) with any combination of read scopes supported by your gateway (`calendar.read` for `calendar.v1` calendar syncing and events, plus `search.read`, `docs.read`, `tasks.read`, `meetings.read`, `approvals.read`, `mail.read`, `okr.read`, `people.read`, `org.read` for the corresponding read-only multi-domain operations). Only operations whose gateway feature and credential scope are both present are advertised in `hello.connector.operations`. The plugin shares the same `gateway_url` and `gateway_token` configuration shape as `openlark` and can share the same gateway instance.

## License

MIT (see [../../LICENSE](../../LICENSE)).
