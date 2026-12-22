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

## Outbound event flow

`publish_outbound` (in `src/discord/queue.rs`) wraps a `DiscordOutbound` work
item in a CloudEvent (`type = discord.event_name`, `source = /events/discord/outbound`)
and publishes it to `discord.outbound_topic`. The chart wires:

- topic `discord-outbound`;
- KafkaSource `photo-archive-discord-outbound-kafka-source` (consumer group
  `photo-archive-discord-outbound`, `initialOffset: earliest`, retry 5 with
  exponential backoff and a DLQ service);
- Trigger `photo-archive-discord-outbound-trigger` filtered on that
  KafkaSource's CloudEvent `source`.

The KafkaSource sinks to the service root `/`. The root CloudEvent handler
dispatches by payload shape: a `DiscordOutbound` payload (`action: "message"`
or `action: "reaction"`) is routed to the Discord consumer handler, which calls
the Serenity sender and records the result. Response outcomes are `sent`,
`edited`, `skipped`, `reaction_applied`, or `disabled` (acknowledged without
delivery when Discord is not configured). Delivery errors return 500 so the
Knative delivery spec retries; retries resolve the same `discord_messages` row
and edit instead of duplicating.

```json
{
  "specversion": "1.0",
  "type": "com.enchantednatures.photo.discord.outbound",
  "source": "/events/discord/outbound",
  "data": {
    "action": "message",
    "message": {
      "dedupe_key": "run-completed:42",
      "kind": "run_completed",
      "channel_id": "123456789012345678",
      "content": "Run complete",
      "embeds": []
    }
  }
}
```

`discord.outbound_topic` must differ from `kafka.topic`, `kafka.publish_topic`,
and `kafka.dlq_topic` (validated at startup), and topic names contain no dots.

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
