# Discord Integration

The service integrates with Discord over **HTTP only** — there is no gateway
WebSocket and no always-on bot pod. It fits the existing Knative service that
scales to zero.

## Architecture

```
Kafka (discord-outbound)                          Discord
        │                                            ▲
        ▼                                            │ REST (serenity Http)
  photo-archive (Knative)  ── outbound messages ─────┘
        ▲                    records message/reaction state in PostgreSQL
        │ signed interactions
  Discord slash commands / buttons
```

- **Inbound** — Discord slash commands and component interactions arrive as
  ed25519-signed HTTP requests at `POST /api/v1/discord/interactions`.
- **Outbound** — notification/callback work is published to the
  `discord-outbound` Kafka topic and consumed through the existing
  KafkaSource → service flow. The Serenity HTTP client delivers messages,
  embeds, edits, and reactions; every send is idempotent via a dedupe key.
- **State** — `discord_messages` records each outbound message and its
  delivery state; `discord_reactions` records reaction state per message,
  emoji, and actor.

## Enabling

Discord is disabled by default. Enable it by adding the keys documented in
`docs/CONFIGURATION.md` to the `photo-archive-secrets` Secret, then setting
`discord-enabled: "true"`. The chart injects them into the service as
`APP__DISCORD__*` environment variables. If the optional keys are absent the
service keeps its disabled default and still starts.

## Configuration

See the Discord section of `docs/CONFIGURATION.md` for the full field table.
Key invariants enforced at startup:

- All credential fields and at least one allowlist entry are required when
  `enabled` is true.
- `outbound_topic` must be non-empty and must not contain dots (Kubernetes
  object names derive from topic names).
- `webhook_url`, when set, must be an `https://` URL.
- Digest window/max items must be greater than zero.

## Milestones

The integration is tracked in GitHub milestones:

1. Discord integration foundation — config, tables, outbound queue, sender
2. Discord interactions and slash commands — endpoint, commands, callbacks, buttons
