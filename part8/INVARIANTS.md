# Part 8 — Kafka invariants

Keep these when extending producers or consumers.

## Two A2A directions (unchanged)

| Direction | Mechanism |
|-----------|-----------|
| Client → agent | HTTP A2A API (`SendMessage`, `GetTask`, …) |
| Agent → client | Server **POSTs** to registered webhook |

Kafka is **neither** on the wire. It is your infrastructure **after** the webhook POST.

## Do

- **Produce** when you observe A2A-side events (webhook body in `PushNotificationReceiver`)
- **Consume** for audit, orchestration, replay — outside A2A
- Key records by `taskId` for per-task ordering

## Don't

- Treat Kafka as an A2A transport binding or `SendMessage` replacement
- Have clients publish work to Kafka instead of calling the agent
- Wrap a Kafka consumer and call it “receiving A2A push” — the agent POSTs to **your** HTTPS URL first

## Event shape

`TaskEventRecord`: `taskId`, `contextId`, `source=push-webhook`, `receivedAt`, raw webhook `payload`.

Normalized schema versioning and idempotency are out of scope for this slice.
