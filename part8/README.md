# Part 8 — Atomic Timekeeper

Kafka as an **event backbone behind A2A push** — not as transport.

A2A stays on **HTTP** (client calls the agent; agent POSTs webhooks). Your webhook handler **produces** task events to Kafka for audit, fan-out, and replay.

```
Client  --HTTP SendMessage-->  Agent (:8081)
Agent   --HTTP POST webhook-->  Receiver (:8082)
Receiver  --Kafka produce-->  a2a.task.events
Consumers  --Kafka consume-->  audit / replay / orchestrators
```

**Diagram:** [diagram/a2a-part8-kafka-backbone.png](diagram/a2a-part8-kafka-backbone.png)

---

## Prerequisites

- JDK 17+, Maven 3.9+
- Kafka at `localhost:9092` (or edit config below)
  - Homebrew: `brew services start kafka`
  - Docker: see `../bridge/kafka.properties.example` for broker settings

---

## Quick run (four terminals)

All commands assume repo root. Implementation lives in `../bridge/` (same Maven module).

**1 — Build once**

```bash
cd bridge && mvn -q package -DskipTests
```

**2 — Agent**

```bash
cd bridge && java -jar target/quarkus-app/quarkus-run.jar
```

**3 — Audit consumer (live tail)**

```bash
cd bridge && mvn -q exec:java -Dexec.mainClass=local.a2a.bridge.kafka.TaskEventAuditConsumer
```

**4 — Client + embedded webhook receiver (publishes to Kafka)**

```bash
cd bridge && A2A_BRIDGE_COUNTDOWN_SECONDS=20 \
  mvn -q exec:java -Dexec.mainClass=local.a2a.bridge.client.PushCountdownClient
```

**5 — Replay (after countdown finishes)**

```bash
cd bridge && mvn -q exec:java -Dexec.mainClass=local.a2a.bridge.kafka.TaskEventReplayConsumer
```

Or use helpers: `./scripts/run-agent.sh`, `./scripts/run-audit.sh`, etc.

---

## What to expect

| Step | Signal |
|------|--------|
| Client starts | `Kafka task-event publishing enabled (kafka.properties.local)` |
| Each webhook | `[kafka] published task event key=<taskId> topic=a2a.task.events` |
| Audit | `[audit] task=<id> source=push-webhook at=<timestamp>` |
| Replay | Re-reads same records from earliest offset, then exits |

---

## Configuration

| File | Purpose |
|------|---------|
| `../bridge/kafka.properties.local` | Default local broker (committed) |
| `../bridge/kafka.properties` | Your secrets / managed cluster (gitignored) |
| `../bridge/kafka.properties.example` | Template |

Managed Kafka:

```bash
cp ../bridge/kafka.properties.example ../bridge/kafka.properties
# edit bootstrap.servers, sasl.*, etc.
export A2A_BRIDGE_KAFKA_CONFIG=kafka.properties
```

Optional env vars:

| Variable | Default | Meaning |
|----------|---------|---------|
| `A2A_BRIDGE_KAFKA_CONFIG` | `kafka.properties.local` | Kafka client properties path |
| `A2A_BRIDGE_COUNTDOWN_SECONDS` | `60` | Demo countdown length |
| `A2A_BRIDGE_WEBHOOK_PORT` | `8082` | Webhook receiver port |
| `A2A_BRIDGE_BASE_URL` | `http://localhost:8081` | Agent URL |

---

## Code map (Part 8 only)

All under `../bridge/src/main/java/local/a2a/bridge/`:

| Class | Role |
|-------|------|
| `kafka/TaskEventPublisher` | Webhook → Kafka produce |
| `kafka/TaskEventRecord` | Event envelope (`taskId`, `source`, `payload`) |
| `kafka/TaskEventAuditConsumer` | Live consumer |
| `kafka/TaskEventReplayConsumer` | Replay demo |
| `kafka/BridgeKafkaConfig` | Topic name + serializer defaults |
| `kafka/KafkaPropertiesLoader` | Loads `kafka.properties*` |
| `push/PushNotificationReceiver` | HTTP webhook ingress + optional publisher |
| `client/PushCountdownClient` | Starts task, embeds receiver |

The Quarkus **agent** on `:8081` is shared infrastructure (countdown + push); Part 8 adds the Kafka layer on the receiver.

**Topic:** `a2a.task.events` (key = `taskId`)

---

## Kafka vs HTTP (this part)

| Direction | Protocol | Part 8 |
|-----------|----------|--------|
| Client → agent | HTTP JSON-RPC | Yes — `SendMessage` |
| Agent → client | HTTP POST (A2A push) | Yes — webhook |
| Durable fan-out / replay | Kafka | Yes — after webhook |
| Client reads Kafka | — | **No** |
| SSE / poll | HTTP | Not used in this demo |

Compare to Kafka-as-transport POC: `/Users/pbrebner/a2a-kafka` (all A2A on `a2a.requests` / `a2a.updates`).

---

## Design rule (one line)

Kafka records **facts that already happened on A2A HTTP** — it does not replace `SendMessage` or Agent Cards.

More detail: [INVARIANTS.md](INVARIANTS.md)
